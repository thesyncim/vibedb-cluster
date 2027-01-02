package exchange

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strconv"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/templatepage"

	"github.com/thesyncim/vibedb-cluster/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/crc32c"
	"github.com/thesyncim/vibemem/memlife"
)

type sideSpan struct {
	off uint32
	len uint32
}

func (e *csb2EncState) resetForPool() bool {
	e.strRows = memlife.ResetSlice(e.strRows, maxPooledCSB2Bytes/24)
	e.cols = memlife.ResetSlice(e.cols, int(MaxBlockColumns))
	for i := range e.stages {
		st := &e.stages[i]
		st.reset()
		st.ints = memlife.ReuseCap(st.ints, 8192)
		st.bytes = memlife.ReuseBytes(st.bytes, maxPooledCSB2Bytes)
		st.ends = memlife.ReuseCap(st.ends, 8192)
		st.nulls = memlife.ReuseBytes(st.nulls, 8192)
		st.bools = memlife.ReuseBytes(st.bools, 8192)
	}
	e.rawBuf = memlife.ReuseBytes(e.rawBuf, maxPooledCSB2Bytes)
	e.lz4Buf = memlife.ReuseBytes(e.lz4Buf, maxPooledCSB2Bytes)
	e.sideArena = memlife.ReuseBytes(e.sideArena, maxPooledCSB2Bytes)
	e.sideSpans = memlife.ReuseCap(e.sideSpans, int(MaxBlockColumns))
	e.probeBuf = memlife.ReuseBytes(e.probeBuf, maxPooledCSB2Bytes)
	e.tplBuf = memlife.ReuseBytes(e.tplBuf, maxPooledCSB2Bytes)
	e.nullWords = memlife.ReuseCap(e.nullWords, 8192/64)
	e.uuidBuf = memlife.ReuseBytes(e.uuidBuf, maxPooledCSB2Bytes)
	e.uuidMask = memlife.ReuseBytes(e.uuidMask, 8192)
	e.tplSc.Reset()
	return cap(e.spec) <= int(MaxBlockColumns) && cap(e.stages) <= int(MaxBlockColumns)
}

func (d *csb2DecState) resetForPool() bool {
	for i := range d.colBufs {
		clear(d.colBufs[i])
	}
	d.dictCells = memlife.ResetSlice(d.dictCells, 65536)
	d.dictSeen = memlife.ReuseCap(d.dictSeen, 65536)
	allDictIDs := d.dictIDs[:cap(d.dictIDs)]
	for i := range allDictIDs {
		allDictIDs[i] = memlife.ReuseCap(allDictIDs[i], 65536)
	}
	if cap(d.dictIDs) > int(MaxBlockColumns) {
		d.dictIDs = nil
	} else {
		d.dictIDs = d.dictIDs[:0]
	}
	d.u64 = memlife.ReuseCap(d.u64, 65536)
	d.lz4Buf = memlife.ReuseBytes(d.lz4Buf, maxPooledCSB2Bytes)
	d.tplRows = memlife.ResetSlice(d.tplRows, 65536)
	d.tplScratch = memlife.ReuseBytes(d.tplScratch, maxPooledCSB2Bytes)
	d.tplArena = memlife.ReuseBytes(d.tplArena, maxPooledCSB2Bytes)
	d.tplOffs = memlife.ReuseCap(d.tplOffs, 65536)
	d.tplLens = memlife.ReuseCap(d.tplLens, 65536)
	return cap(d.spec) <= int(MaxBlockColumns) && cap(d.colBufs) <= int(MaxBlockColumns)
}

type csb2EncState struct {
	spec       []colwire.StreamColSpec
	need       []colwire.StreamColSpec
	enc        *colwire.StreamBatchEncoder
	kinds      []uint8
	cols       []colwire.StreamColData
	strRows    [][]byte
	stages     []csb2ColStage
	rawBuf     []byte
	lz4Buf     []byte
	lz4Comp    lz4.Compressor
	sideArena  []byte
	sideSpans  []sideSpan
	probeDictE *colwire.StreamBatchEncoder
	probeStrE  *colwire.StreamBatchEncoder
	probeCols  [1]colwire.StreamColData
	probeBuf   []byte
	tplSc      templatepage.EncodeScratch
	tplBuf     []byte
	nullWords  []uint64
	uuidBuf    []byte
	uuidMask   []byte
}

func (e *csb2EncState) ensureEncoder(kinds []uint8) *colwire.StreamBatchEncoder {
	e.need = fillCSB2Spec(e.need[:0], kinds)
	if e.enc == nil || !slices.Equal(e.spec, e.need) {
		e.spec = slices.Grow(e.spec[:0], len(e.need))[:len(e.need)]
		copy(e.spec, e.need)
		e.enc = colwire.NewStreamBatchEncoder(e.spec)
	} else {
		e.enc.Reset()
	}
	return e.enc
}

func xcb2SideBytes(kinds []uint8, n int) int {
	bm := bitmapBytes(n)
	total := 0
	for _, k := range kinds {
		base := k & xcbColKindMask
		if base == xcbColNull || base == xcbColTemplate {
			continue
		}
		if k&xcbColHasNullBit != 0 {
			total += bm
		}
		if base == xcbColBool {
			total += bm
		}
	}
	return total
}

func fillNullWords(dst []uint64, nulls []byte, n int) []uint64 {
	words := (n + 63) >> 6
	dst = slices.Grow(dst[:0], words)[:words]
	clear(dst)
	for i, b := range nulls {
		if b == 0 {
			continue
		}
		dst[i>>3] |= uint64(b) << uint((i&7)*8)
	}
	return dst
}

// measureColwireCol encodes one string column via colwire's existing encoder
// and returns its exact byte contribution inside a CSB2 frame (5-byte dir entry
// + column payload).
func (e *csb2EncState) measureColwireCol(kind uint8, rows [][]byte) (int, bool) {
	var enc *colwire.StreamBatchEncoder
	if kind == xcbColDict {
		if e.probeDictE == nil {
			e.probeDictE = colwire.NewStreamBatchEncoder([]colwire.StreamColSpec{
				{Type: colwire.StreamColDict, MaxDictEntries: colwire.DefaultStreamDictMaxEntries},
			})
		} else {
			e.probeDictE.Reset()
		}
		enc = e.probeDictE
	} else {
		if e.probeStrE == nil {
			e.probeStrE = colwire.NewStreamBatchEncoder([]colwire.StreamColSpec{
				{Type: colwire.StreamColStructural},
			})
		} else {
			e.probeStrE.Reset()
		}
		enc = e.probeStrE
	}
	var err error
	e.probeCols[0] = colwire.StreamColData{Strings: rows}
	e.probeBuf, err = enc.EncodeBatchInto(e.probeBuf[:0], e.probeCols[:])
	if err != nil || len(e.probeBuf) < 20 {
		return 0, false
	}
	// Strip CSB2 frame header (16) and CRC32C trailer (4) to keep dir(5)+payload.
	return len(e.probeBuf) - 20, true
}

// tryEncodeUUID encodes a canonical 36-byte UUID column into e.uuidBuf using
// vibecodec/structural.ParseUUIDStrict (16 B/row + 1-byte case mode + optional
// ceil(nonNull/8) uppercase bitmask). NULL rows are omitted from the raw array
// and case mask. Returns (encoded, ok).
func (e *csb2EncState) tryEncodeUUID(st *csb2ColStage, rows [][]byte, n int) ([]byte, bool) {
	nonNull := n
	if st.hasNull {
		nonNull = n - popcountBitmap(st.nulls[:bitmapBytes(n)])
	}
	if nonNull <= 0 {
		return nil, false
	}
	maskCap := bitmapBytes(nonNull)
	e.uuidMask = slices.Grow(e.uuidMask[:0], maskCap)[:maskCap]
	clear(e.uuidMask)

	rawTotal := nonNull * xcbUUIDRawBytes
	e.uuidBuf = slices.Grow(e.uuidBuf[:0], 1+maskCap+rawTotal)[:1+maskCap+rawTotal]
	// Write raw 16-byte UUIDs starting after worst-case header (1 + maskCap);
	// if mode != xcbUUIDFlagMixed we compact down by maskCap bytes at the end.
	rawBase := 1 + maskCap
	pos := rawBase
	k := 0
	anyLower := false
	anyUpper := false
	for i := range n {
		if st.hasNull && bitmapGet(st.nulls, i) {
			continue
		}
		upper, ok := structural.ParseUUIDStrict(e.uuidBuf[pos:pos+xcbUUIDRawBytes], rows[i])
		if !ok {
			return nil, false
		}
		if upper {
			anyUpper = true
			bitmapSet(e.uuidMask, k)
		} else if !anyLower && uuidHasLowerHex(rows[i]) {
			anyLower = true
		}
		pos += xcbUUIDRawBytes
		k++
	}
	mode := xcbUUIDFlagAllLower
	switch {
	case anyLower && anyUpper:
		mode = xcbUUIDFlagMixed
	case anyUpper:
		mode = xcbUUIDFlagAllUpper
	}
	e.uuidBuf[0] = mode
	if mode == xcbUUIDFlagMixed {
		copy(e.uuidBuf[1:1+maskCap], e.uuidMask)
		return e.uuidBuf[:1+maskCap+rawTotal], true
	}
	copy(e.uuidBuf[1:1+rawTotal], e.uuidBuf[rawBase:rawBase+rawTotal])
	return e.uuidBuf[:1+rawTotal], true
}

func firstNonNullString(st *csb2ColStage, rows [][]byte) ([]byte, bool) {
	if !st.hasNull {
		if len(rows) == 0 {
			return nil, false
		}
		return rows[0], true
	}
	for i, r := range rows {
		if !bitmapGet(st.nulls, i) {
			return r, true
		}
	}
	return nil, false
}

func (e *csb2EncState) encodeStages(dst []byte, stages []csb2ColStage, n int) ([]byte, bool) {
	numCols := len(stages)
	if numCols == 0 || numCols > int(MaxBlockColumns) || n < xcb2MinRows {
		return dst, false
	}
	e.kinds = slices.Grow(e.kinds[:0], numCols)[:numCols]
	e.sideSpans = slices.Grow(e.sideSpans[:0], numCols)[:numCols]
	clear(e.sideSpans)
	e.sideArena = e.sideArena[:0]
	e.cols = e.cols[:0]

	// Determine whether existing non-upgraded columns already require the XCB2
	// body CRC32C trailer so EncUUID/EncTemplate size comparisons are exact.
	hasSide := false
	totalStrRows := 0
	for c := range stages {
		st := &stages[c]
		k := st.kind
		if k == xcbColBool || (k != xcbColNull && st.hasNull) {
			hasSide = true
		}
		if k == xcbColDecimal || k == xcbColStructural || k == xcbColDict {
			totalStrRows += n
		}
	}

	e.strRows = slices.Grow(e.strRows[:0], totalStrRows)[:totalStrRows]
	bm := bitmapBytes(n)
	csbCols := 0
	rowOff := 0
	for c := range stages {
		st := &stages[c]
		k := st.kind
		if k == xcbColNull {
			e.kinds[c] = xcbColNull
			continue
		}
		if k == xcbColBool {
			if st.hasNull {
				k |= xcbColHasNullBit
			}
			e.kinds[c] = k
			continue
		}
		if k == xcbColInt64 {
			if st.hasNull {
				k |= xcbColHasNullBit
			}
			e.kinds[c] = k
			csbCols++
			continue
		}

		chunk := e.strRows[rowOff : rowOff+n]
		rowOff += n
		var start uint32
		b := st.bytes
		ends := st.ends[:n]
		for i, end := range ends {
			chunk[i] = b[start:end:end]
			start = end
		}

		if k == xcbColDecimal {
			if st.hasNull {
				k |= xcbColHasNullBit
			}
			e.kinds[c] = k
			csbCols++
			continue
		}

		defaultKind := pickStringColKindStaged(st)
		extraBodyCRC := 0
		if !hasSide {
			extraBodyCRC = xcb2CRCBytes
		}

		// Try binary 16-byte EncUUID when the column looks like canonical UUIDs.
		first, hasNonNull := firstNonNullString(st, chunk)
		chosen := false
		if hasNonNull && looksUUIDShape(first) {
			if uuidBytes, ok := e.tryEncodeUUID(st, chunk, n); ok {
				// Check cardinality even though pickStringColKindStaged short-circuits
				// UUIDs to xcbColStructural, so low-cardinality repeated UUID columns
				// choose xcbColDict when smaller than 16 B/row binary UUIDs.
				compareKind := defaultKind
				if compareKind != xcbColDict {
					sample := min(n, 128)
					var seen stringKindSampler
					for i := range sample {
						if st.hasNull && bitmapGet(st.nulls, i) {
							continue
						}
						seen.add(chunk[i])
						if seen.distinct*2 > sample {
							break
						}
					}
					if seen.distinct > 0 && seen.distinct*2 <= sample {
						compareKind = xcbColDict
					}
				}
				win := false
				if compareKind == xcbColDict {
					if baseBytes, bok := e.measureColwireCol(xcbColDict, chunk); bok {
						if len(uuidBytes)+extraBodyCRC < baseBytes {
							win = true
						} else {
							defaultKind = xcbColDict
						}
					}
				} else {
					// Competing CSW1+UUID payload inside CSB2 costs:
					// dir(5) + CSW1(12) + VS(8) + mode(1) + [ceil(n/8)] + n*16 + CSW1_CRC(4).
					baseBytes := 30 + n*xcbUUIDRawBytes
					if uuidBytes[0] == xcbUUIDFlagMixed {
						baseBytes += bm
					}
					win = len(uuidBytes)+extraBodyCRC < baseBytes
				}
				if win {
					off := uint32(len(e.sideArena))
					e.sideArena = append(e.sideArena, uuidBytes...)
					e.sideSpans[c] = sideSpan{off: off, len: uint32(len(uuidBytes))}
					uk := xcbColUUID
					if st.hasNull {
						uk |= xcbColHasNullBit
					}
					e.kinds[c] = uk
					hasSide = true
					chosen = true
				}
			}
		}

		// Try structured EncTemplate (VTP1) when strictly smaller than existing encoding.
		if !chosen && hasNonNull && n >= xcb2TemplateMinRows && n <= templatepage.MaxPageRows &&
			!(defaultKind == xcbColStructural && looksPureTimestampOrIPv4(first)) &&
			!(defaultKind == xcbColDict && len(b) < n*16) {
			if baseBytes, bok := e.measureColwireCol(defaultKind, chunk); bok {
				nullSaved := 0
				var nullWords []uint64
				if st.hasNull {
					nullSaved = bm
					e.nullWords = fillNullWords(e.nullWords, st.nulls[:bm], n)
					nullWords = e.nullWords
				}
				// EncTemplate stores uint32(pageLen) + VTP1 bytes with nulls embedded in VTP1.
				gate := baseBytes + nullSaved - 4 - extraBodyCRC
				if gate > templatepage.HeaderSize {
					tplOut, tplOK, tplErr := templatepage.EncodeIfSmallerWithScratch(e.tplBuf[:0], chunk, nullWords, gate, &e.tplSc)
					if tplErr == nil && tplOK && len(tplOut) < gate {
						e.tplBuf = tplOut
						off := uint32(len(e.sideArena))
						e.sideArena = append(e.sideArena, tplOut...)
						e.sideSpans[c] = sideSpan{off: off, len: uint32(len(tplOut))}
						e.kinds[c] = xcbColTemplate
						hasSide = true
						chosen = true
					}
				}
			}
		}

		if !chosen {
			if st.hasNull {
				defaultKind |= xcbColHasNullBit
			}
			e.kinds[c] = defaultKind
			csbCols++
		}
	}

	e.cols = slices.Grow(e.cols[:0], csbCols)[:csbCols]
	colIdx := 0
	rowOff = 0
	for c := range stages {
		st := &stages[c]
		origKind := st.kind
		base := e.kinds[c] & xcbColKindMask
		var chunk [][]byte
		if origKind == xcbColDecimal || origKind == xcbColDict || origKind == xcbColStructural {
			chunk = e.strRows[rowOff : rowOff+n]
			rowOff += n
		}
		if isCSB2SideOnlyKind(base) {
			continue
		}
		if base == xcbColInt64 {
			e.cols[colIdx] = colwire.StreamColData{Ints: st.ints[:n]}
		} else {
			e.cols[colIdx] = colwire.StreamColData{Strings: chunk}
		}
		colIdx++
	}

	// Build raw payload: optional side section + optional CSB2 frame.
	// If side-only (no CSB2 columns), store rowCount(4) + side section.
	sideLen := xcb2SideBytes(e.kinds, n)
	for c, k := range e.kinds {
		switch k & xcbColKindMask {
		case xcbColUUID:
			sideLen += int(e.sideSpans[c].len)
		case xcbColTemplate:
			sideLen += 4 + int(e.sideSpans[c].len)
		}
	}
	rawBuf := e.rawBuf[:0]
	if csbCols == 0 {
		var rcBuf [4]byte
		binary.LittleEndian.PutUint32(rcBuf[:], uint32(n))
		rawBuf = append(rawBuf, rcBuf[:]...)
	}
	if sideLen > 0 {
		rawBuf = slices.Grow(rawBuf, sideLen)
		for c, k := range e.kinds {
			st := &stages[c]
			base := k & xcbColKindMask
			if base == xcbColNull {
				continue
			}
			if base == xcbColTemplate {
				sp := e.sideSpans[c]
				rawBuf = binary.LittleEndian.AppendUint32(rawBuf, sp.len)
				rawBuf = append(rawBuf, e.sideArena[sp.off:sp.off+sp.len]...)
				continue
			}
			if k&xcbColHasNullBit != 0 {
				rawBuf = append(rawBuf, st.nulls[:bm]...)
			}
			switch base {
			case xcbColBool:
				rawBuf = append(rawBuf, st.bools[:bm]...)
			case xcbColUUID:
				sp := e.sideSpans[c]
				rawBuf = append(rawBuf, e.sideArena[sp.off:sp.off+sp.len]...)
			}
		}
	}
	if csbCols > 0 {
		enc := e.ensureEncoder(e.kinds)
		var err error
		rawBuf, err = enc.EncodeBatchInto(rawBuf, e.cols)
		if err != nil {
			return dst, false
		}
	}
	e.rawBuf = rawBuf

	flags := uint8(0)
	payload := rawBuf
	var rawLenPrefix [4]byte
	if len(rawBuf) >= xcb2LZ4MinBytes {
		bound := lz4.CompressBlockBound(len(rawBuf))
		e.lz4Buf = slices.Grow(e.lz4Buf[:0], bound)[:bound]
		nComp, cerr := e.lz4Comp.CompressBlock(rawBuf, e.lz4Buf)
		// Only apply LZ4 when it saves at least 12.5% (including the 4-byte raw length prefix).
		if cerr == nil && nComp > 0 && nComp+4 < len(rawBuf)-len(rawBuf)/8 {
			flags = xcb2FlagLZ4
			binary.LittleEndian.PutUint32(rawLenPrefix[:], uint32(len(rawBuf)))
			payload = e.lz4Buf[:nComp]
		}
	}

	start := len(dst)
	hdrLen := xcb2HeaderFixed + numCols + xcb2CRCBytes
	if cap(dst)-start < hdrLen {
		grown := make([]byte, start+hdrLen)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+hdrLen]
	}
	hdr := dst[start : start+xcb2HeaderFixed+numCols]
	copy(hdr[:4], xcb2Magic)
	hdr[4] = xcb2Version
	hdr[5] = flags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(numCols))
	copy(hdr[8:], e.kinds)
	hdrCRC := crc32c.Checksum(hdr)
	binary.LittleEndian.PutUint32(dst[start+xcb2HeaderFixed+numCols:start+hdrLen], hdrCRC)
	bodyStart := len(dst)
	if flags&xcb2FlagLZ4 != 0 {
		dst = append(dst, rawLenPrefix[:]...)
	}
	dst = append(dst, payload...)
	if flags&xcb2FlagLZ4 != 0 || xcb2HasSideBytes(e.kinds) || csbCols == 0 {
		dst = binary.LittleEndian.AppendUint32(dst, crc32c.Checksum(dst[bodyStart:]))
	}
	return dst, true
}

func (e *csb2EncState) tryEncodeRows(dst []byte, rows *colwire.Rows) ([]byte, bool) {
	n := rows.Len()
	numCols := rows.Columns()
	if n < xcb2MinRows || numCols == 0 || numCols > int(MaxBlockColumns) {
		return dst, false
	}
	if cap(e.stages) < numCols {
		e.stages = make([]csb2ColStage, numCols)
	} else {
		e.stages = e.stages[:numCols]
	}
	for c := range numCols {
		if !e.stages[c].appendAllCells(rows.Column(c)) {
			return dst, false
		}
	}
	return e.encodeStages(dst, e.stages, n)
}

func parseXCB2Header(data []byte, wantCols int) (kinds []uint8, flags uint8, body []byte, err error) {
	if len(data) < xcb2HeaderFixed+xcb2CRCBytes+4 {
		return nil, 0, nil, ErrBlockData
	}
	if !isXCB2(data) || data[4] != xcb2Version || (data[5]&^uint8(xcb2FlagLZ4)) != 0 {
		return nil, 0, nil, ErrBlockData
	}
	flags = data[5]
	colCount := int(binary.LittleEndian.Uint16(data[6:8]))
	if colCount == 0 || colCount != wantCols || uint64(colCount) > uint64(MaxBlockColumns) {
		return nil, 0, nil, ErrBlockData
	}
	hdrEnd := xcb2HeaderFixed + colCount
	frameStart := hdrEnd + xcb2CRCBytes
	if len(data) < frameStart+4 {
		return nil, 0, nil, ErrBlockData
	}
	wantCRC := binary.LittleEndian.Uint32(data[hdrEnd:frameStart])
	if crc32c.Checksum(data[:hdrEnd]) != wantCRC {
		return nil, 0, nil, ErrBlockData
	}
	kinds = data[xcb2HeaderFixed:hdrEnd]
	csbCols := 0
	for _, k := range kinds {
		base := k & xcbColKindMask
		if base > xcbColUUID {
			return nil, 0, nil, ErrBlockData
		}
		if (base == xcbColNull || base == xcbColTemplate) && k&xcbColHasNullBit != 0 {
			return nil, 0, nil, ErrBlockData
		}
		if !isCSB2SideOnlyKind(base) {
			csbCols++
		}
	}
	hasSide := xcb2HasSideBytes(kinds)
	minBody := 20
	if flags&xcb2FlagLZ4 != 0 {
		minBody = 4 + 1 + xcb2CRCBytes
	} else if csbCols == 0 {
		minBody = 4 + xcb2CRCBytes
	} else if hasSide {
		minBody = 20 + xcb2CRCBytes
	}
	if len(data) < frameStart+minBody {
		return nil, 0, nil, ErrBlockData
	}
	return kinds, flags, data[frameStart:], nil
}

type csb2DecState struct {
	spec        []colwire.StreamColSpec
	need        []colwire.StreamColSpec
	dec         *colwire.StreamBatchDecoder
	view        colwire.CSB2FrameView
	out         colwire.StreamBatchOutput
	sc          colwire.StreamDictScratch
	u64         []uint64
	dictIDs     [][]uint32
	dictCells   []query.Cell
	dictSeen    []uint32
	dictSeenGen uint32
	colBufs     [][]query.Cell
	tmp         colwire.Rows
	lz4Buf      []byte
	tplPage     templatepage.Page
	tplMeta     templatepage.Template
	tplLits     [templatepage.MaxParts + 1][]byte
	tplParts    [templatepage.MaxParts]templatepage.PartDesc
	tplScratch  []byte
	tplRows     [][]byte
	tplArena    []byte
	tplOffs     []uint32
	tplLens     []int32
}

// checkTemplateDecodedBound rejects crafted VTP1 pages whose fixed literals
// and fixed-width parts alone would expand beyond budget bytes.
func checkTemplateDecodedBound(p *templatepage.Page, tpl *templatepage.Template, budget int) bool {
	var total uint64
	for t := range p.TemplateCount() {
		if !p.TemplateInto(t, tpl) {
			return false
		}
		var rowFixed uint64 = 2 // surrounding JSON quotes
		for _, lit := range tpl.Literals {
			rowFixed += uint64(len(lit))
		}
		for i := range tpl.NumParts {
			pd := &tpl.Parts[i]
			switch pd.Kind {
			case templatepage.PartHex, templatepage.PartRaw, templatepage.PartUint:
				if pd.Param > 0 {
					rowFixed += uint64(pd.Param)
				}
			}
		}
		rows := uint64(tpl.RowCount)
		if rows > 0 && rowFixed > uint64(budget)/rows {
			return false
		}
		total += rows * rowFixed
		if total > uint64(budget) {
			return false
		}
	}
	return true
}

func (d *csb2DecState) ensureScratch(columns, n int) {
	if cap(d.colBufs) < columns {
		d.colBufs = make([][]query.Cell, columns)
	} else {
		d.colBufs = d.colBufs[:columns]
	}
	needRebuild := d.tmp.Columns() != columns || d.tmp.Len() < n
	for c := range columns {
		if cap(d.colBufs[c]) < n {
			d.colBufs[c] = make([]query.Cell, n)
			needRebuild = true
		} else if needRebuild {
			d.colBufs[c] = d.colBufs[c][:n]
		}
	}
	if needRebuild {
		targetN := max(n, d.tmp.Len())
		if d.tmp.Columns() != columns {
			targetN = n
		}
		d.tmp.Reset(0)
		for c := range columns {
			if len(d.colBufs[c]) < targetN {
				d.colBufs[c] = make([]query.Cell, targetN)
			} else {
				d.colBufs[c] = d.colBufs[c][:targetN]
			}
			d.tmp.SetColumn(c, d.colBufs[c])
		}
	}
}

func (d *csb2DecState) ensureDecoder(kinds []uint8) *colwire.StreamBatchDecoder {
	d.need = fillCSB2Spec(d.need[:0], kinds)
	if d.dec == nil || !slices.Equal(d.spec, d.need) {
		d.spec = slices.Grow(d.spec[:0], len(d.need))[:len(d.need)]
		copy(d.spec, d.need)
		d.dec = colwire.NewStreamBatchDecoder(d.spec)
	} else {
		d.dec.Reset()
	}
	return d.dec
}

var decPow10 = [11]float64{
	1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
}

// fastParseDecimalFloat64 parses common plain canonical decimals (e.g. "123.45",
// "-0.5") without strconv overhead, falling back to strconv.ParseFloat.
func fastParseDecimalFloat64(raw []byte) (float64, bool) {
	n := len(raw)
	if n == 0 {
		return 0, false
	}
	// Fast path: optional '-', up to 15 total digits, optional single '.'.
	if n <= 18 {
		pos := 0
		neg := false
		if raw[0] == '-' {
			neg = true
			pos = 1
		}
		if pos < n {
			var mant uint64
			digits := 0
			fracDigits := 0
			seenDot := false
			ok := true
			for ; pos < n; pos++ {
				b := raw[pos]
				if b == '.' {
					if seenDot {
						ok = false
						break
					}
					seenDot = true
					continue
				}
				d := b - '0'
				if d > 9 {
					ok = false
					break
				}
				digits++
				if digits > 15 {
					ok = false
					break
				}
				mant = mant*10 + uint64(d)
				if seenDot {
					fracDigits++
				}
			}
			if ok && digits > 0 && fracDigits <= 10 {
				f := float64(mant)
				if fracDigits > 0 {
					f /= decPow10[fracDigits]
				}
				if neg {
					f = -f
				}
				return f, true
			}
		}
	}
	f, err := strconv.ParseFloat(byteview.String(raw), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func isValidCleanStringContent(b []byte) bool {
	const (
		ones   uint64 = 0x0101010101010101
		highs  uint64 = 0x8080808080808080
		quotes uint64 = ones * '"'
		backs  uint64 = ones * '\\'
	)
	i := 0
	for len(b)-i >= 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		q := w ^ quotes
		bk := w ^ backs
		if (((q-ones)&^q)|((bk-ones)&^bk))&highs != 0 {
			return false
		}
		i += 8
	}
	for ; i < len(b); i++ {
		if b[i] == '"' || b[i] == '\\' {
			return false
		}
	}
	return true
}

// readXCB2 decodes an XCB2/CSB2 batch into rows. If reusableArena is non-nil it
// reuses *reusableArena (zero allocations once warm); otherwise it allocates a
// single flat noscan []byte slab when non-integer columns are present so decoded
// cells remain valid after decoder.Detach().
func readXCB2(rows *colwire.Rows, batch *Batch, columns int, reusableArena *[]byte) error {
	st := csb2DecPool.Get()
	defer csb2DecPool.Put(st)
	return readXCB2WithState(st, rows, batch, columns, reusableArena)
}

func readXCB2WithState(st *csb2DecState, rows *colwire.Rows, batch *Batch, columns int, reusableArena *[]byte) error {
	kinds, flags, body, err := parseXCB2Header(batch.Data, columns)
	if err != nil {
		return err
	}
	n := int(batch.Rows)
	if n <= 0 || uint64(columns)*uint64(n) > MaxBlockCells {
		return ErrBlockData
	}
	csbCols := 0
	for _, k := range kinds {
		if !isCSB2SideOnlyKind(k) {
			csbCols++
		}
	}
	hasSide := xcb2HasSideBytes(kinds)
	rawPayload := body
	if flags&xcb2FlagLZ4 != 0 || hasSide || csbCols == 0 {
		bodyPayloadLen := len(body) - xcb2CRCBytes
		if crc32c.Checksum(body[:bodyPayloadLen]) != binary.LittleEndian.Uint32(body[bodyPayloadLen:]) {
			return ErrBlockData
		}
		rawPayload = body[:bodyPayloadLen]
	}
	minSideLen := xcb2SideBytes(kinds, n)
	if flags&xcb2FlagLZ4 != 0 {
		rawLenU := uint64(binary.LittleEndian.Uint32(rawPayload[:4]))
		if rawLenU < uint64(minSideLen) || rawLenU > uint64(maxDecodedBlock) {
			return ErrBlockData
		}
		rawLen := int(rawLenU)
		st.lz4Buf = slices.Grow(st.lz4Buf[:0], rawLen)[:rawLen]
		uncomp, uerr := lz4.UncompressBlock(rawPayload[4:], st.lz4Buf)
		if uerr != nil || uncomp != rawLen {
			return ErrBlockData
		}
		rawPayload = st.lz4Buf[:uncomp]
	}

	off := 0
	if csbCols == 0 {
		if len(rawPayload) < 4 {
			return ErrBlockData
		}
		if int(binary.LittleEndian.Uint32(rawPayload[:4])) != n {
			return ErrBlockData
		}
		off = 4
	}
	// Walk the side section once to determine its exact byte length and
	// validate variable-length EncUUID and EncTemplate payloads before opening
	// the trailing CSB2 frame.
	bm := bitmapBytes(n)
	side := rawPayload[off:]
	sideLen := 0
	st.tplArena = st.tplArena[:0]
	st.tplOffs = st.tplOffs[:0]
	st.tplLens = st.tplLens[:0]
	st.tplMeta.Literals = st.tplLits[:]
	st.tplMeta.Parts = st.tplParts[:]
	preArenaBytes := 0
	preLogicalBytes := 0
	for _, k := range kinds {
		base := k & xcbColKindMask
		var nulls []byte
		if k&xcbColHasNullBit != 0 {
			if len(side)-sideLen < bm {
				return ErrBlockData
			}
			nulls = side[sideLen : sideLen+bm]
			if !bitmapTailZero(nulls, n) {
				return ErrBlockData
			}
			sideLen += bm
		}
		switch base {
		case xcbColBool:
			if len(side)-sideLen < bm {
				return ErrBlockData
			}
			if !bitmapTailZero(side[sideLen:sideLen+bm], n) {
				return ErrBlockData
			}
			sideLen += bm
		case xcbColUUID:
			if sideLen >= len(side) {
				return ErrBlockData
			}
			mode := side[sideLen]
			sideLen++
			if mode > xcbUUIDFlagMixed {
				return ErrBlockData
			}
			nonNull := n
			if nulls != nil {
				nonNull = n - popcountBitmap(nulls)
			}
			if nonNull <= 0 {
				return ErrBlockData
			}
			if mode == xcbUUIDFlagMixed {
				maskLen := bitmapBytes(nonNull)
				if len(side)-sideLen < maskLen {
					return ErrBlockData
				}
				if !bitmapTailZero(side[sideLen:sideLen+maskLen], nonNull) {
					return ErrBlockData
				}
				sideLen += maskLen
			}
			rawBytes := uint64(nonNull) * xcbUUIDRawBytes
			if rawBytes > uint64(len(side)-sideLen) {
				return ErrBlockData
			}
			sideLen += int(rawBytes)
			entryTotal := nonNull * (xcbUUIDTextLen + 2)
			preArenaBytes += entryTotal
			preLogicalBytes += entryTotal
			if preLogicalBytes > maxDecodedBlock {
				return ErrBlockData
			}
		case xcbColTemplate:
			if len(side)-sideLen < 4 {
				return ErrBlockData
			}
			pageLen := binary.LittleEndian.Uint32(side[sideLen : sideLen+4])
			sideLen += 4
			if pageLen < templatepage.HeaderSize || uint64(pageLen) > uint64(len(side)-sideLen) || uint64(pageLen) > uint64(maxDecodedBlock) {
				return ErrBlockData
			}
			pageBytes := side[sideLen : sideLen+int(pageLen)]
			sideLen += int(pageLen)
			if err := templatepage.OpenInto(&st.tplPage, pageBytes); err != nil {
				return errors.Join(ErrBlockData, err)
			}
			if st.tplPage.RowCount() != n {
				return ErrBlockData
			}
			if !checkTemplateDecodedBound(&st.tplPage, &st.tplMeta, maxDecodedBlock-preLogicalBytes) {
				return ErrBlockData
			}
			var derr error
			st.tplScratch, st.tplRows, derr = st.tplPage.DecodeAllInto(st.tplScratch[:0], st.tplRows[:0])
			if derr != nil || len(st.tplRows) != n {
				return ErrBlockData
			}
			st.tplOffs = slices.Grow(st.tplOffs, n)
			st.tplLens = slices.Grow(st.tplLens, n)
			for i, raw := range st.tplRows {
				if st.tplPage.IsNull(i) {
					st.tplOffs = append(st.tplOffs, 0)
					st.tplLens = append(st.tplLens, -1)
					continue
				}
				if !isValidCleanStringContent(raw) {
					return ErrBlockData
				}
				entryBytes := len(raw) + 2
				preArenaBytes += entryBytes
				preLogicalBytes += entryBytes
				if preLogicalBytes > maxDecodedBlock {
					return ErrBlockData
				}
				st.tplOffs = append(st.tplOffs, uint32(len(st.tplArena)))
				st.tplLens = append(st.tplLens, int32(len(raw)))
				st.tplArena = append(st.tplArena, raw...)
			}
		}
	}
	side = side[:sideLen]
	frame := rawPayload[off+sideLen:]

	var dec *colwire.StreamBatchDecoder
	if csbCols == 0 {
		if len(frame) != 0 {
			return ErrBlockData
		}
	} else {
		dec = st.ensureDecoder(kinds)
		if err := colwire.OpenCSB2FrameView(frame, &st.view); err != nil {
			return errors.Join(ErrBlockData, err)
		}
		if st.view.FrameSeq != dec.FrameSeq() || st.view.RowCount != n || st.view.ColCount != csbCols {
			return ErrBlockData
		}
		csbIdx := 0
		for _, k := range kinds {
			base := k & xcbColKindMask
			if isCSB2SideOnlyKind(base) {
				continue
			}
			enc, _ := st.view.Column(csbIdx)
			switch base {
			case xcbColInt64:
				if enc != colwire.StreamEncFORDelta {
					return ErrBlockData
				}
			case xcbColDecimal:
				if enc != colwire.StreamEncALPDecimal {
					return ErrBlockData
				}
			case xcbColDict:
				if enc != colwire.StreamEncDict {
					return ErrBlockData
				}
			case xcbColStructural:
				if enc != colwire.StreamEncStructural && enc != colwire.StreamEncTextLZ4 {
					return ErrBlockData
				}
			}
			csbIdx++
		}
		st.out.Prepare(st.spec)
		st.out.RowCount = n
		if cap(st.dictIDs) < csbCols {
			grown := make([][]uint32, csbCols)
			copy(grown, st.dictIDs[:cap(st.dictIDs)])
			st.dictIDs = grown
		} else {
			st.dictIDs = st.dictIDs[:csbCols]
		}
		dec.BeginDictSnapshots()
		for i, s := range st.spec {
			enc, payload := st.view.Column(i)
			switch s.Type {
			case colwire.StreamColInt64:
				var out []int64
				var ok bool
				out, st.u64, ok = colwire.FORDeltaDecodeI64Into(st.out.Cols[i].Ints[:0], payload, n, st.u64[:0])
				if !ok {
					dec.RollbackDictSnapshots()
					return ErrBlockData
				}
				st.out.Cols[i].Ints = out
			case colwire.StreamColDecimal:
				b, r, _, derr := colwire.DecodeALPDecimalWireInto(st.out.StringBytes[i][:0], st.out.Cols[i].Strings[:0], payload, &st.sc)
				if derr != nil {
					dec.RollbackDictSnapshots()
					return errors.Join(ErrBlockData, derr)
				}
				st.out.StringBytes[i] = b
				st.out.Cols[i].Strings = r
			case colwire.StreamColDict:
				ids, derr := dec.DecodeDictColumnIDsInto(i, st.dictIDs[i][:0], payload)
				if derr != nil {
					dec.RollbackDictSnapshots()
					return errors.Join(ErrBlockData, derr)
				}
				st.dictIDs[i] = ids
			case colwire.StreamColStructural:
				var b []byte
				var r [][]byte
				var derr error
				if enc == colwire.StreamEncTextLZ4 {
					b, r, st.lz4Buf, derr = colwire.DecodeTextLZ4Into(st.out.StringBytes[i][:0], st.out.Cols[i].Strings[:0], st.lz4Buf, payload, n)
				} else {
					b, r, _, derr = colwire.DecodeStructuralWireInto(st.out.StringBytes[i][:0], st.out.Cols[i].Strings[:0], payload, &st.sc)
				}
				if derr != nil {
					dec.RollbackDictSnapshots()
					return errors.Join(ErrBlockData, derr)
				}
				st.out.StringBytes[i] = b
				st.out.Cols[i].Strings = r
			}
		}
		dec.CommitFrame()
	}

	// Pre-compute total flat byte slab needed for non-null decimals and quoted strings.
	// Dictionary columns deduplicate both validation and arena copies across unique IDs.
	sideOff := 0
	colIdx := 0
	arenaBytes := preArenaBytes
	logicalBytes := preLogicalBytes
	for _, k := range kinds {
		base := k & xcbColKindMask
		var nulls []byte
		if k&xcbColHasNullBit != 0 {
			nulls = side[sideOff : sideOff+bm]
			sideOff += bm
		}
		switch base {
		case xcbColBool:
			sideOff += bm
			continue
		case xcbColNull:
			continue
		case xcbColUUID:
			mode := side[sideOff]
			sideOff++
			nonNull := n
			if nulls != nil {
				nonNull = n - popcountBitmap(nulls)
			}
			if mode == xcbUUIDFlagMixed {
				sideOff += bitmapBytes(nonNull)
			}
			sideOff += nonNull * xcbUUIDRawBytes
			continue
		case xcbColTemplate:
			pageLen := int(binary.LittleEndian.Uint32(side[sideOff : sideOff+4]))
			sideOff += 4 + pageLen
			continue
		}
		switch base {
		case xcbColDecimal:
			strs := st.out.Cols[colIdx].Strings
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				if nulls != nil && bitmapGet(nulls, i) {
					continue
				}
				arenaBytes += len(raw)
				logicalBytes += len(raw)
			}
		case xcbColDict:
			ids := st.dictIDs[colIdx]
			if len(ids) != n {
				return ErrBlockData
			}
			dictCount, _, ok := dec.DictState(colIdx)
			if !ok {
				return ErrBlockData
			}
			st.dictSeenGen++
			if st.dictSeenGen == 0 {
				clear(st.dictSeen)
				st.dictSeenGen = 1
			}
			gen := st.dictSeenGen
			if cap(st.dictSeen) < dictCount {
				st.dictSeen = make([]uint32, dictCount)
			} else {
				st.dictSeen = st.dictSeen[:dictCount]
			}
			for i, id := range ids {
				if nulls != nil && bitmapGet(nulls, i) {
					continue
				}
				raw, ok := dec.DictEntry(colIdx, id)
				if !ok {
					return ErrBlockData
				}
				entryBytes := len(raw) + 2
				logicalBytes += entryBytes
				if st.dictSeen[id] != gen {
					st.dictSeen[id] = gen
					if !isValidCleanStringContent(raw) {
						return ErrBlockData
					}
					arenaBytes += entryBytes
				}
			}
		case xcbColStructural:
			strs := st.out.Cols[colIdx].Strings
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				if nulls != nil && bitmapGet(nulls, i) {
					continue
				}
				entryBytes := len(raw) + 2
				arenaBytes += entryBytes
				logicalBytes += entryBytes
			}
		}
		if logicalBytes > maxDecodedBlock {
			return ErrBlockData
		}
		colIdx++
	}

	var arena []byte
	if arenaBytes > 0 {
		if reusableArena != nil {
			arena = slices.Grow((*reusableArena)[:0], arenaBytes)[:arenaBytes]
		} else {
			arena = make([]byte, arenaBytes)
		}
	}

	st.ensureScratch(columns, n)
	arenaPos := 0
	sideOff = 0
	colIdx = 0
	tplCursor := 0
	for c, k := range kinds {
		base := k & xcbColKindMask
		cells := st.colBufs[c][:n]
		var nulls []byte
		if k&xcbColHasNullBit != 0 {
			nulls = side[sideOff : sideOff+bm]
			sideOff += bm
		}
		switch base {
		case xcbColNull:
			for i := range n {
				cells[i] = query.NullCell()
			}
		case xcbColBool:
			bools := side[sideOff : sideOff+bm]
			sideOff += bm
			for i := range n {
				if nulls != nil && bitmapGet(nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				cells[i] = query.BoolCell(bitmapGet(bools, i))
			}
		case xcbColUUID:
			mode := side[sideOff]
			sideOff++
			nonNull := n
			if nulls != nil {
				nonNull = n - popcountBitmap(nulls)
			}
			var mask []byte
			if mode == xcbUUIDFlagMixed {
				maskLen := bitmapBytes(nonNull)
				mask = side[sideOff : sideOff+maskLen]
				sideOff += maskLen
			}
			raw := side[sideOff : sideOff+nonNull*xcbUUIDRawBytes]
			sideOff += nonNull * xcbUUIDRawBytes
			uk := 0
			for i := range n {
				if nulls != nil && bitmapGet(nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				isUpper := mode == xcbUUIDFlagAllUpper || (mode == xcbUUIDFlagMixed && bitmapGet(mask, uk))
				end := arenaPos + xcbUUIDTextLen + 2
				dst := arena[arenaPos:end:end]
				dst[0] = '"'
				structural.FormatUUID(dst[1:1], raw[uk*xcbUUIDRawBytes:(uk+1)*xcbUUIDRawBytes], isUpper)
				dst[xcbUUIDTextLen+1] = '"'
				cells[i] = query.QuotedStringCell(dst)
				arenaPos = end
				uk++
			}
		case xcbColTemplate:
			pageLen := int(binary.LittleEndian.Uint32(side[sideOff : sideOff+4]))
			sideOff += 4 + pageLen
			for i := range n {
				l := st.tplLens[tplCursor]
				if l < 0 {
					cells[i] = query.NullCell()
					tplCursor++
					continue
				}
				off := st.tplOffs[tplCursor]
				raw := st.tplArena[off : off+uint32(l)]
				tplCursor++
				end := arenaPos + int(l) + 2
				dst := arena[arenaPos:end:end]
				dst[0] = '"'
				copy(dst[1:], raw)
				dst[int(l)+1] = '"'
				cells[i] = query.QuotedStringCell(dst)
				arenaPos = end
			}
		case xcbColInt64:
			vals := st.out.Cols[colIdx].Ints
			colIdx++
			if len(vals) != n {
				return ErrBlockData
			}
			if nulls == nil {
				for i, v := range vals {
					cells[i] = query.Int64Cell(v)
				}
			} else {
				for i, v := range vals {
					if bitmapGet(nulls, i) {
						cells[i] = query.NullCell()
					} else {
						cells[i] = query.Int64Cell(v)
					}
				}
			}
		case xcbColDecimal:
			strs := st.out.Cols[colIdx].Strings
			colIdx++
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				if nulls != nil && bitmapGet(nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				f, ok := fastParseDecimalFloat64(raw)
				if !ok {
					return ErrBlockData
				}
				end := arenaPos + len(raw)
				copy(arena[arenaPos:end], raw)
				cells[i] = query.FloatSpellingCell(f, arena[arenaPos:end:end])
				arenaPos = end
			}
		case xcbColDict:
			ids := st.dictIDs[colIdx]
			dictCount, _, ok := dec.DictState(colIdx)
			if !ok {
				return ErrBlockData
			}
			st.dictSeenGen++
			if st.dictSeenGen == 0 {
				clear(st.dictSeen)
				st.dictSeenGen = 1
			}
			gen := st.dictSeenGen
			if cap(st.dictSeen) < dictCount {
				st.dictSeen = make([]uint32, dictCount)
			} else {
				st.dictSeen = st.dictSeen[:dictCount]
			}
			if cap(st.dictCells) < dictCount {
				st.dictCells = make([]query.Cell, dictCount)
			} else {
				st.dictCells = st.dictCells[:dictCount]
			}
			seen := st.dictSeen
			dictCells := st.dictCells
			if nulls == nil {
				for i, id := range ids {
					if seen[id] != gen {
						seen[id] = gen
						raw, _ := dec.DictEntry(colIdx, id)
						end := arenaPos + len(raw) + 2
						dst := arena[arenaPos:end:end]
						dst[0] = '"'
						copy(dst[1:], raw)
						dst[len(raw)+1] = '"'
						dictCells[id] = query.QuotedStringCell(dst)
						arenaPos = end
					}
					cells[i] = dictCells[id]
				}
			} else {
				for i, id := range ids {
					if bitmapGet(nulls, i) {
						cells[i] = query.NullCell()
						continue
					}
					if seen[id] != gen {
						seen[id] = gen
						raw, _ := dec.DictEntry(colIdx, id)
						end := arenaPos + len(raw) + 2
						dst := arena[arenaPos:end:end]
						dst[0] = '"'
						copy(dst[1:], raw)
						dst[len(raw)+1] = '"'
						dictCells[id] = query.QuotedStringCell(dst)
						arenaPos = end
					}
					cells[i] = dictCells[id]
				}
			}
			colIdx++
		case xcbColStructural:
			strs := st.out.Cols[colIdx].Strings
			colIdx++
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				if nulls != nil && bitmapGet(nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				if !isValidCleanStringContent(raw) {
					return ErrBlockData
				}
				end := arenaPos + len(raw) + 2
				dst := arena[arenaPos:end:end]
				dst[0] = '"'
				copy(dst[1:], raw)
				dst[len(raw)+1] = '"'
				cells[i] = query.QuotedStringCell(dst)
				arenaPos = end
			}
		default:
			return ErrBlockData
		}
	}
	rows.Reset(columns)
	rows.AppendRange(&st.tmp, 0, n)
	if reusableArena != nil && arenaBytes > 0 {
		*reusableArena = arena
	}
	return nil
}

// BlockDecoder decodes both XCB2/CSB2 and legacy colwire v1 exchange blocks
// with zero warm heap allocations when cells are consumed before the next call.
type BlockDecoder struct {
	legacy colwire.Decoder
	arena  []byte
}

// Read decodes batch into rows. Cells remain valid until the next Read, Detach,
// or Release call.
func (d *BlockDecoder) Read(rows *colwire.Rows, batch *Batch, columns int) error {
	if isXCB2(batch.Data) {
		return readXCB2(rows, batch, columns, &d.arena)
	}
	return ReadBlock(&d.legacy, rows, batch, columns)
}

// Detach drops borrowed text arenas so previously read cells remain immutable
// while the decoder serves subsequent blocks.
func (d *BlockDecoder) Detach() {
	d.legacy.Detach()
	d.arena = nil
}

// Release releases transient scratch while retaining reusable backing memory.
func (d *BlockDecoder) Release() {
	d.legacy.Release()
	d.arena = d.arena[:0]
}

// materializeStageToHeld converts pointer-free staged columns back into
// colwire.Rows when a later batch forces a fallback to legacy colwire v1.
func materializeStageToHeld(stages []csb2ColStage, n int, held *colwire.Rows, arena []byte) ([]byte, error) {
	numCols := len(stages)
	held.Reset(0)
	if n == 0 {
		held.Reset(numCols)
		return arena, nil
	}
	for c := range stages {
		st := &stages[c]
		cells := make([]query.Cell, n)
		switch st.kind {
		case xcbColNull:
			for i := range n {
				cells[i] = query.NullCell()
			}
		case xcbColBool:
			for i := range n {
				if st.hasNull && bitmapGet(st.nulls, i) {
					cells[i] = query.NullCell()
				} else {
					cells[i] = query.BoolCell(bitmapGet(st.bools, i))
				}
			}
		case xcbColInt64:
			for i := range n {
				if st.hasNull && bitmapGet(st.nulls, i) {
					cells[i] = query.NullCell()
				} else {
					cells[i] = query.Int64Cell(st.ints[i])
				}
			}
		case xcbColDecimal:
			var start uint32
			for i := range n {
				end := st.ends[i]
				raw := st.bytes[start:end]
				start = end
				if st.hasNull && bitmapGet(st.nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				f, ok := fastParseDecimalFloat64(raw)
				if !ok {
					return arena, ErrBlockData
				}
				off := len(arena)
				arena = append(arena, raw...)
				cells[i] = query.FloatSpellingCell(f, arena[off:len(arena):len(arena)])
			}
		case xcbColDict, xcbColStructural:
			var start uint32
			for i := range n {
				end := st.ends[i]
				raw := st.bytes[start:end]
				start = end
				if st.hasNull && bitmapGet(st.nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				off := len(arena)
				arena = append(arena, '"')
				arena = append(arena, raw...)
				arena = append(arena, '"')
				cells[i] = query.QuotedStringCell(arena[off:len(arena):len(arena)])
			}
		default:
			return arena, ErrBlockData
		}
		held.SetColumn(c, cells)
	}
	return arena, nil
}
