package shardservice

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"unicode/utf8"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb-cluster/internal/colwire"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibemem/memlife"
)

// A result travels as a colwire stream after its column names. No rows is
// four zero bytes, which no batch starts with.

// resultDecodeBytes bounds the vectors and texts one frame may decode to. A
// frame's values take at most maxFrameBody before compression, and a value of
// a few bytes decodes to as many as three machine words.
const resultDecodeBytes = 4 * maxFrameBody

const emptyResult = "\x00\x00\x00\x00"

var errBadResultRows = errors.New("shardservice: result rows are malformed")

// Limit the batch geometry as well as encoded bytes. A compressed column
// may represent many more cells than its wire length suggests.
const (
	maxPooledResultColumns = 256
	maxPooledResultCells   = 32 << 10
	maxPooledResultBytes   = 1 << 20
)

func poolResultShape(rows, columns int) bool {
	return columns <= maxPooledResultColumns && rows <= maxPooledResultCells/max(1, columns)
}

var resultWriterPool = memlife.NewPool(func() *colwire.StreamWriter {
	return colwire.NewStreamWriter(0, colwire.StreamOptions{})
}, nil)

// resultWriter is a pooled stream writer over a frame buffer: the values of
// the result go straight into the frame.
type resultWriter struct {
	*colwire.StreamWriter
	at      int
	columns int
}

// beginResultRows starts a result of columns columns at the end of dst. The
// result fails with colwire.ErrStreamBytes beyond maxBytes before compression.
func beginResultRows(dst []byte, columns, maxBytes int) resultWriter {
	w := resultWriter{StreamWriter: resultWriterPool.Get(), at: len(dst), columns: columns}
	w.SetMaxBytes(maxBytes)
	w.Reset(columns, dst)
	return w
}

// finish returns the frame with the result in place.
func (w resultWriter) finish() []byte {
	if w.Rows() == 0 {
		return w.abandon()
	}
	b := w.Finish()
	w.release()
	return b
}

// abandon returns the frame buffer with an empty result.
func (w resultWriter) abandon() []byte {
	b := append(w.Buffer()[:w.at], emptyResult...)
	w.release()
	return b
}

// finishRead returns the frame with the result in place, or as far as it got
// when the read failed with err, and the result's rows.
func (w resultWriter) finishRead(err error) ([]byte, int) {
	rows := w.Rows()
	if err == nil {
		return w.finish(), rows
	}
	b := w.Buffer()
	w.release()
	return b, rows
}

func (w resultWriter) release() {
	keep := poolResultShape(w.Rows(), w.columns) && len(w.Buffer())-w.at <= maxPooledResultBytes
	w.Release()
	if keep {
		resultWriterPool.Put(w.StreamWriter)
	}
}

func (e *encbuf) resultRows(rows *colwire.Rows, columns int) error {
	if rows.Len() == 0 {
		e.b = append(e.b, emptyResult...)
		return nil
	}
	if rows.Columns() != columns {
		return errRowArity
	}
	if rows.Len() > maxRows {
		return errFieldTooLarge
	}
	w := beginResultRows(e.b, columns, maxFrameBody)
	if err := w.EncodeRows(rows); err != nil {
		e.b = w.abandon()
		return errFrameTooLarge
	}
	e.b = w.finish()
	return nil
}

var resultDecoderPool = memlife.NewPool(nil, func(d *colwire.Decoder) bool {
	keep := poolResultShape(d.Rows(), d.Columns())
	d.Detach()
	return keep
})

// resultRows decodes a result into resp. Its cells borrow the frame. When
// allowRaw and ws.RawColwire are set, it validates the colwire stream headers
// and CRC32C checksums without building [][]query.Cell, recording the raw
// stream slice in ws.RawStream.
func (d *deccur) resultRows(resp *ShardResponse, columns int, bounds resultBounds, ws *ResponseDecodeWorkspace, allowRaw bool) error {
	if d.bad() {
		return d.why
	}
	if len(d.b) >= len(emptyResult) && string(d.b[:len(emptyResult)]) == emptyResult {
		if allowRaw && ws != nil && ws.RawColwire {
			ws.RawIsCWPT = false
			ws.RawStream = nil
			ws.RawRows = 0
			ws.RawColumns = columns
			ws.RawLimits = colwire.DecodeLimits{Columns: columns, Rows: bounds.rows, Cells: bounds.bytes, Bytes: resultDecodeBytes}
		}
		d.b = d.b[len(emptyResult):]
		return nil
	}
	if columns == 0 {
		return errRowArity
	}
	limits := colwire.DecodeLimits{Columns: columns, Rows: bounds.rows, Cells: bounds.bytes, Bytes: resultDecodeBytes}
	if allowRaw && ws != nil && ws.RawColwire && (colwire.IsPassthrough(d.b) || isCSBA(d.b)) {
		rows, rest, err := scanAdaptiveStream(d.b, limits)
		if err != nil {
			return errBadResultRows
		}
		ws.RawIsCWPT = true
		end := len(d.b) - len(rest)
		ws.RawStream = d.b[:end:end]
		ws.RawRows = rows
		ws.RawColumns = columns
		ws.RawLimits = limits
		d.b = rest
		resp.Rows = colwire.Rows{}
		return nil
	}
	if allowRaw && ws != nil && ws.RawColwire && !colwire.IsPlainBatch(d.b) {
		rows, rest, err := colwire.ScanStream(d.b, limits)
		if err != nil {
			return errBadResultRows
		}
		ws.RawIsCWPT = false
		end := len(d.b) - len(rest)
		ws.RawStream = d.b[:end:end]
		ws.RawRows = rows
		ws.RawColumns = columns
		ws.RawLimits = limits
		d.b = rest
		resp.Rows = colwire.Rows{}
		return nil
	}
	if colwire.IsPassthrough(d.b) || isCSBA(d.b) {
		if ws != nil {
			rest, err := decodeCWPTIntoRows(&ws.rows, &ws.cwptBuf, d.b, limits)
			if err != nil {
				return errBadResultRows
			}
			d.b = rest
			resp.Rows = ws.rows
			return nil
		}
		var arena []byte
		rest, err := decodeCWPTIntoRows(&resp.Rows, &arena, d.b, limits)
		if err != nil {
			return errBadResultRows
		}
		d.b = rest
		return nil
	}
	if ws != nil {
		rest, err := ws.decoder.ReadRows(&ws.rows, d.b, limits)
		if err != nil {
			return errBadResultRows
		}
		d.b = rest
		resp.Rows = ws.rows
		return nil
	}
	decoder := resultDecoderPool.Get()
	rest, err := decoder.ReadRows(&resp.Rows, d.b, limits)
	resultDecoderPool.Put(decoder)
	if err != nil {
		return errBadResultRows
	}
	d.b = rest
	return nil
}

const (
	csbaMagic0    = 'C'
	csbaMagic1    = 'S'
	csbaMagic2    = 'B'
	csbaMagic3    = 'A'
	csbaVersion   = 1
	csbaHdrLen    = 20
	csbaFlagNulls = 0x01
)

func isCSBA(src []byte) bool {
	return len(src) >= 4 &&
		src[0] == csbaMagic0 && src[1] == csbaMagic1 &&
		src[2] == csbaMagic2 && src[3] == csbaMagic3
}

func parseCSBAFrame(src []byte, limits colwire.DecodeLimits) (colTypes []byte, nullColMask []byte, nullRows []byte, csb2Frame []byte, nrows int, bodyLen int, rest []byte, err error) {
	if len(src) < csbaHdrLen || !isCSBA(src) || src[4] != csbaVersion {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	flags := src[5]
	if flags&^csbaFlagNulls != 0 {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	ncols := int(binary.LittleEndian.Uint16(src[6:8]))
	rows := binary.LittleEndian.Uint32(src[8:12])
	bl := binary.LittleEndian.Uint32(src[12:16])
	wantSum := binary.LittleEndian.Uint32(src[16:20])
	if ncols != limits.Columns || ncols <= 0 ||
		uint64(bl) > uint64(len(src)-csbaHdrLen) ||
		(limits.Bytes > 0 && uint64(bl) > uint64(limits.Bytes)) {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	body := src[csbaHdrLen : csbaHdrLen+int(bl) : csbaHdrLen+int(bl)]
	if storeio.PageChecksum(body) != wantSum {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	if len(body) < ncols {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	colTypes = body[:ncols]
	for _, ct := range colTypes {
		if colwire.StreamColType(ct) > colwire.StreamColStructural {
			return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
		}
	}
	pos := ncols
	if flags&csbaFlagNulls != 0 {
		colMaskBytes := (ncols + 7) / 8
		if uint64(colMaskBytes) > uint64(len(body)-pos) {
			return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
		}
		nullColMask = body[pos : pos+colMaskBytes]
		pos += colMaskBytes
		if tail := uint(ncols & 7); tail != 0 && nullColMask[colMaskBytes-1]>>tail != 0 {
			return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
		}
		nullCols := 0
		for _, b := range nullColMask {
			nullCols += bits.OnesCount8(b)
		}
		rowMaskBytes := (int(rows) + 7) / 8
		totalNullBytes := uint64(nullCols) * uint64(rowMaskBytes)
		if totalNullBytes > uint64(len(body)-pos) {
			return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
		}
		nullRows = body[pos : pos+int(totalNullBytes)]
		pos += int(totalNullBytes)
	}
	csb2Frame = body[pos:len(body):len(body)]
	if len(csb2Frame) < 20 || string(csb2Frame[:4]) != "CSB2" {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	csb2CRC := binary.LittleEndian.Uint32(csb2Frame[len(csb2Frame)-4:])
	if storeio.PageChecksum(csb2Frame[:len(csb2Frame)-4]) != csb2CRC {
		return nil, nil, nil, nil, 0, 0, nil, errBadResultRows
	}
	return colTypes, nullColMask, nullRows, csb2Frame, int(rows), int(bl), src[csbaHdrLen+int(bl):], nil
}

func scanAdaptiveStream(src []byte, limits colwire.DecodeLimits) (rows int, rest []byte, err error) {
	if !colwire.IsPassthrough(src) && !isCSBA(src) {
		return 0, nil, errBadResultRows
	}
	total := 0
	totalBytes := 0
	for colwire.IsPassthrough(src) || isCSBA(src) {
		if colwire.IsPassthrough(src) {
			sub := limits
			if sub.Rows > 0 {
				sub.Rows -= total
			}
			if sub.Bytes > 0 {
				sub.Bytes -= totalBytes
			}
			r, next, serr := colwire.ScanPassthroughStream(src, sub)
			if serr != nil {
				return 0, nil, errBadResultRows
			}
			total += r
			totalBytes += len(src) - len(next)
			src = next
			continue
		}
		_, _, _, _, nrows, bl, next, perr := parseCSBAFrame(src, limits)
		if perr != nil {
			return 0, nil, errBadResultRows
		}
		if (limits.Bytes > 0 && uint64(bl) > uint64(limits.Bytes-totalBytes)) ||
			(limits.Rows > 0 && uint64(nrows) > uint64(limits.Rows-total)) ||
			(nrows != 0 && limits.Columns > 0 && uint64(nrows) > uint64(limits.Cells)/uint64(limits.Columns)-uint64(total)) {
			return 0, nil, errBadResultRows
		}
		total += nrows
		totalBytes += bl
		src = next
	}
	return total, src, nil
}

const (
	cwptMaxDecimalDigits = 16
	cwptMaxDecimalScale  = 22
)

var cwptPow10 = [...]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
}

func parseDecimalCWPT(raw []byte) (int64, int, bool) {
	i := 0
	negative := false
	if len(raw) != 0 && raw[0] == '-' {
		negative = true
		i = 1
	}
	if i >= len(raw) || raw[i]-'0' > 9 || (raw[i] == '0' && i+1 < len(raw) && raw[i+1] != '.') {
		return 0, 0, false
	}
	var u uint64
	dot := -1
	if len(raw) <= cwptMaxDecimalDigits+1 {
		for ; i < len(raw); i++ {
			if d := raw[i] - '0'; d <= 9 {
				u = u*10 + uint64(d)
			} else if raw[i] == '.' && dot < 0 {
				dot = i
			} else {
				return 0, 0, false
			}
		}
	}
	digits := 0
	for ; i < len(raw); i++ {
		c := raw[i]
		if d := c - '0'; d <= 9 {
			if u != 0 || d != 0 {
				digits++
			}
			if digits > cwptMaxDecimalDigits {
				return 0, 0, false
			}
			u = u*10 + uint64(d)
			continue
		}
		if c != '.' || dot >= 0 {
			return 0, 0, false
		}
		dot = i
	}
	scale := len(raw) - dot - 1
	if dot < 0 || scale == 0 || scale > cwptMaxDecimalScale || u >= 1<<53 || (negative && u == 0) {
		return 0, 0, false
	}
	m := int64(u)
	if negative {
		m = -m
	}
	return m, scale, true
}

func isPlainJSONStringContent(b []byte) bool {
	hasNonASCII := false
	for _, ch := range b {
		if ch < 0x20 || ch == '"' || ch == '\\' {
			return false
		}
		if ch >= 0x80 {
			hasNonASCII = true
		}
	}
	return !hasNonASCII || utf8.Valid(b)
}

// parseCWPTCell converts a canonical JSON spelling into a query.Cell.
// Caller guarantees raw lives in *arena (3-index clipped) or in the wire frame
// src, never in pooled decoder scratch.
func parseCWPTCell(raw []byte, arena *[]byte) (query.Cell, error) {
	n := len(raw)
	if n == 0 {
		return query.Cell{}, errBadResultRows
	}
	switch raw[0] {
	case '"':
		if n >= 2 && raw[n-1] == '"' && isPlainJSONStringContent(raw[1:n-1]) {
			return query.QuotedStringCell(raw), nil
		}
	case 'n':
		if n == 4 && string(raw) == "null" {
			return query.NullCell(), nil
		}
	case 't':
		if n == 4 && string(raw) == "true" {
			return query.BoolCell(true), nil
		}
	case 'f':
		if n == 5 && string(raw) == "false" {
			return query.BoolCell(false), nil
		}
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		if m, scale, ok := parseDecimalCWPT(raw); ok {
			return query.FloatSpellingCell(float64(m)/cwptPow10[scale], raw), nil
		}
	}
	return query.ParseJSONCellInto(raw, arena)
}

type cwptDecodeScratch struct {
	dec         colwire.PassthroughDecoder
	blkWS       colwire.PassthroughBlockScratch
	blocks      []storeio.ColumnBlock
	keepIdx     []int
	denseIdx    []int
	presentRows []int
	ints        []int64
	dictEntries [][]byte
	dictCells   []query.Cell
	dictParsed  []uint8
	shapeNext   []int
	shapeLastSR []int
	shapeDense  []int
	csbDec      *colwire.StreamBatchDecoder
	csbSpec     []colwire.StreamColSpec
	csbOut      colwire.StreamBatchOutput
	csbNullOff  []int
}

var cwptDecodePool = memlife.NewPool(nil, (*cwptDecodeScratch).reset)

func (s *cwptDecodeScratch) reset() bool {
	if !poolResultShape(s.dec.Rows(), cap(s.blocks)) ||
		cap(s.keepIdx) > maxPooledResultCells ||
		cap(s.denseIdx) > maxPooledResultCells ||
		cap(s.presentRows) > maxPooledResultCells ||
		cap(s.ints) > maxPooledResultCells ||
		cap(s.dictEntries) > maxPooledResultCells ||
		cap(s.dictCells) > maxPooledResultCells ||
		cap(s.dictParsed) > maxPooledResultCells ||
		cap(s.shapeNext) > maxPooledResultCells ||
		cap(s.shapeDense) > maxPooledResultCells ||
		cap(s.csbSpec) > maxPooledResultColumns {
		return false
	}
	s.dec.Release()
	s.blkWS.Release()
	s.blocks = memlife.ResetSlice(s.blocks[:cap(s.blocks)], maxPooledResultColumns)
	s.dictEntries = memlife.ResetSlice(s.dictEntries[:cap(s.dictEntries)], maxPooledResultCells)
	s.dictCells = memlife.ResetSlice(s.dictCells[:cap(s.dictCells)], maxPooledResultCells)
	s.keepIdx = s.keepIdx[:0]
	s.denseIdx = s.denseIdx[:0]
	s.presentRows = s.presentRows[:0]
	s.ints = s.ints[:0]
	s.dictParsed = s.dictParsed[:0]
	if s.csbDec != nil {
		s.csbDec.Reset()
	}
	cells, size := maxPooledResultCells, maxPooledResultBytes
	cols := s.csbOut.Cols[:cap(s.csbOut.Cols)]
	for i := range cols {
		col := &cols[i]
		cells -= cap(col.Ints) + cap(col.Floats) + cap(col.Strings)
		if cells < 0 {
			return false
		}
		col.Strings = memlife.ResetSlice(col.Strings[:cap(col.Strings)], maxPooledResultCells)
	}
	for _, data := range s.csbOut.StringBytes[:cap(s.csbOut.StringBytes)] {
		size -= cap(data)
		if size < 0 {
			return false
		}
	}
	return true
}

func checkCWPTLimits(nrows, ncols, total int, limits colwire.DecodeLimits) bool {
	if nrows < 0 || ncols <= 0 {
		return false
	}
	if limits.Rows > 0 && (uint64(total) >= uint64(limits.Rows) || uint64(nrows) > uint64(limits.Rows)-uint64(total)) {
		return false
	}
	if limits.Cells > 0 && nrows != 0 {
		maxRowsByCells := uint64(limits.Cells) / uint64(ncols)
		if uint64(total) >= maxRowsByCells || uint64(nrows) > maxRowsByCells-uint64(total) {
			return false
		}
	}
	return true
}

func decodeCWPTIntoRows(dst *colwire.Rows, arena *[]byte, src []byte, limits colwire.DecodeLimits) ([]byte, error) {
	ncols := limits.Columns
	dst.Reset(ncols)
	*arena = (*arena)[:0]
	if ncols <= 0 {
		return nil, errBadResultRows
	}
	s := cwptDecodePool.Get()
	total := 0
	defer func() {
		if poolResultShape(total, ncols) {
			cwptDecodePool.Put(s)
		}
	}()
	s.dec.MaxRows = limits.Rows
	s.dec.MaxBytes = limits.Bytes
	finishErr := func() ([]byte, error) {
		dst.Reset(ncols)
		*arena = (*arena)[:0]
		return nil, errBadResultRows
	}
	rem := src
	for colwire.IsPassthrough(rem) || isCSBA(rem) {
		if isCSBA(rem) {
			colTypes, nullColMask, nullRows, csb2Frame, nrows, _, next, perr := parseCSBAFrame(rem, limits)
			if perr != nil || !checkCWPTLimits(nrows, ncols, total, limits) {
				return finishErr()
			}
			rem = next
			total += nrows
			if nrows == 0 {
				continue
			}
			same := s.csbDec != nil && len(s.csbSpec) == len(colTypes)
			if same {
				for i, ct := range colTypes {
					if s.csbSpec[i].Type != colwire.StreamColType(ct) {
						same = false
						break
					}
				}
			}
			if same {
				s.csbDec.Reset()
			} else {
				s.csbSpec = s.csbSpec[:0]
				for _, ct := range colTypes {
					s.csbSpec = append(s.csbSpec, colwire.StreamColSpec{Type: colwire.StreamColType(ct), MaxDictEntries: 65536})
				}
				s.csbDec = colwire.NewStreamBatchDecoder(s.csbSpec)
			}
			if err := s.csbDec.DecodeBatchInto(&s.csbOut, csb2Frame); err != nil {
				return finishErr()
			}
			s.csbNullOff = resizeSlice(s.csbNullOff, ncols)
			rowMaskBytes := (nrows + 7) / 8
			off := 0
			for c := range ncols {
				if nullColMask != nil && (nullColMask[c>>3]>>(c&7))&1 != 0 {
					s.csbNullOff[c] = off
					off += rowMaskBytes
				} else {
					s.csbNullOff[c] = -1
				}
			}
			origLen := dst.Len()
			cols := dst.EnsureAppend(ncols, nrows)
			for c := range ncols {
				out := cols[c][origLen : origLen+nrows]
				bmOff := s.csbNullOff[c]
				hasNull := bmOff >= 0
				switch colwire.StreamColType(colTypes[c]) {
				case colwire.StreamColInt64:
					ints := s.csbOut.Cols[c].Ints
					if !hasNull {
						for r := range nrows {
							out[r] = query.Int64Cell(ints[r])
						}
					} else {
						bm := nullRows[bmOff : bmOff+rowMaskBytes]
						for r := range nrows {
							if (bm[r>>3]>>(uint(r)&7))&1 != 0 {
								out[r] = query.NullCell()
							} else {
								out[r] = query.Int64Cell(ints[r])
							}
						}
					}
				case colwire.StreamColDecimal:
					strs := s.csbOut.Cols[c].Strings
					for r := range nrows {
						if hasNull && (nullRows[bmOff+(r>>3)]>>(uint(r)&7))&1 != 0 {
							out[r] = query.NullCell()
							continue
						}
						raw := strs[r]
						start := len(*arena)
						*arena = append(*arena, raw...)
						end := len(*arena)
						owned := (*arena)[start:end:end]
						if m, scale, ok := parseDecimalCWPT(owned); ok {
							out[r] = query.FloatSpellingCell(float64(m)/cwptPow10[scale], owned)
						} else {
							cell, err := query.ParseJSONCellInto(owned, arena)
							if err != nil {
								return finishErr()
							}
							out[r] = cell
						}
					}
				case colwire.StreamColDict, colwire.StreamColStructural:
					strs := s.csbOut.Cols[c].Strings
					for r := range nrows {
						if hasNull && (nullRows[bmOff+(r>>3)]>>(uint(r)&7))&1 != 0 {
							out[r] = query.NullCell()
							continue
						}
						raw := strs[r]
						if !isPlainJSONStringContent(raw) {
							return finishErr()
						}
						start := len(*arena)
						*arena = append(*arena, '"')
						*arena = append(*arena, raw...)
						*arena = append(*arena, '"')
						end := len(*arena)
						out[r] = query.QuotedStringCell((*arena)[start:end:end])
					}
				default:
					return finishErr()
				}
				if limits.Bytes > 0 && len(*arena) > limits.Bytes {
					return finishErr()
				}
			}
			dst.CommitAppend(nrows)
			continue
		}

		// A shorter frame can hide columns and masks from the next Release.
		s.dec.Release()
		var err error
		rem, err = s.dec.Decode(rem)
		if err != nil || s.dec.Columns() != ncols {
			return finishErr()
		}
		rows := s.dec.Rows()
		if !checkCWPTLimits(rows, ncols, total, limits) {
			return finishErr()
		}
		total += rows
		if rows == 0 {
			continue
		}
		keepMask := s.dec.KeepMask()
		origLen := dst.Len()
		cols := dst.EnsureAppend(ncols, rows)

		if !s.dec.IsMultiShape() && keepMask == nil {
			// Single-shape without row mask (covers SkipRows == 0, SkipRows > 0, and cross streams).
			blocks, err := s.dec.DecodeToBlocks(s.blocks, &s.blkWS)
			if err != nil {
				return finishErr()
			}
			s.blocks = blocks
			for c := range ncols {
				out := cols[c][origLen : origLen+rows]
				blk := &blocks[c]
				switch blk.Kind {
				case storeio.ColumnBlockMissing:
					for r := range rows {
						out[r] = query.NullCell()
					}
				case storeio.ColumnBlockInts:
					if blk.Nulls == nil {
						for r := range rows {
							out[r] = query.Int64Cell(blk.Ints[r])
						}
					} else {
						dense := 0
						for r := range rows {
							if (blk.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
								out[r] = query.NullCell()
							} else {
								out[r] = query.Int64Cell(blk.Ints[dense])
								dense++
							}
						}
					}
				case storeio.ColumnBlockDict:
					nDict := len(blk.Entries)
					s.dictCells = resizeSlice(s.dictCells, nDict)
					s.dictParsed = resizeSlice(s.dictParsed, nDict)
					clear(s.dictParsed)
					if blk.Nulls == nil {
						for r := range rows {
							id := int(blk.Codes[r])
							if uint(id) >= uint(nDict) {
								return finishErr()
							}
							if s.dictParsed[id] == 0 {
								cell, perr := parseCWPTCell(blk.Entries[id], arena)
								if perr != nil {
									return finishErr()
								}
								s.dictCells[id] = cell
								s.dictParsed[id] = 1
							}
							out[r] = s.dictCells[id]
						}
					} else {
						dense := 0
						for r := range rows {
							if (blk.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
								out[r] = query.NullCell()
								continue
							}
							id := int(blk.Codes[dense])
							dense++
							if uint(id) >= uint(nDict) {
								return finishErr()
							}
							if s.dictParsed[id] == 0 {
								cell, perr := parseCWPTCell(blk.Entries[id], arena)
								if perr != nil {
									return finishErr()
								}
								s.dictCells[id] = cell
								s.dictParsed[id] = 1
							}
							out[r] = s.dictCells[id]
						}
					}
				case storeio.ColumnBlockJSON:
					for r := range rows {
						if blk.Nulls != nil && (blk.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
							out[r] = query.NullCell()
							continue
						}
						sp := blk.Spans[r]
						start := len(*arena)
						*arena = append(*arena, blk.Data[sp.Start:sp.End]...)
						end := len(*arena)
						owned := (*arena)[start:end:end]
						cell, perr := parseCWPTCell(owned, arena)
						if perr != nil {
							return finishErr()
						}
						out[r] = cell
					}
				default:
					return finishErr()
				}
				if limits.Bytes > 0 && len(*arena) > limits.Bytes {
					return finishErr()
				}
			}
			dst.CommitAppend(rows)
			continue
		}

		if !s.dec.IsMultiShape() && keepMask != nil {
			// Single-shape with row mask: selective column gathers directly into colwire.Rows.
			s.keepIdx = resizeSlice(s.keepIdx, rows)
			k := 0
			for i, b := range keepMask {
				for b != 0 && k < rows {
					bit := bits.TrailingZeros8(b)
					s.keepIdx[k] = i*8 + bit
					k++
					b &= b - 1
				}
			}
			if k != rows {
				return finishErr()
			}
			for c := range ncols {
				out := cols[c][origLen : origLen+rows]
				v, mode, colMask := s.dec.ShapeColumn(0, c)
				if mode == storeio.RawColAbsent {
					for r := range rows {
						out[r] = query.NullCell()
					}
					continue
				}
				if mode != storeio.RawColAllPresent && mode != storeio.RawColMasked {
					return finishErr()
				}
				switch {
				case v.IsIntStream():
					if mode == storeio.RawColAllPresent {
						if rows*4 <= v.Rows() {
							vals, handled, derr := v.DecodeSelectedIntsInto(s.ints, s.keepIdx)
							if derr != nil {
								return finishErr()
							}
							if handled {
								s.ints = vals
								for r := range rows {
									out[r] = query.Int64Cell(vals[r])
								}
								break
							}
						}
						vals, derr := v.DecodeInts(s.ints)
						if derr != nil {
							return finishErr()
						}
						s.ints = vals
						for r, lr := range s.keepIdx {
							out[r] = query.Int64Cell(vals[lr])
						}
					} else {
						s.denseIdx = s.denseIdx[:0]
						s.presentRows = s.presentRows[:0]
						mc := denseMaskCursor{mask: colMask}
						for r, lr := range s.keepIdx {
							di, ok := mc.next(lr)
							if !ok {
								out[r] = query.NullCell()
								continue
							}
							s.denseIdx = append(s.denseIdx, di)
							s.presentRows = append(s.presentRows, r)
						}
						if len(s.denseIdx) == 0 {
							break
						}
						if len(s.denseIdx)*4 <= v.Rows() {
							vals, handled, derr := v.DecodeSelectedIntsInto(s.ints, s.denseIdx)
							if derr != nil {
								return finishErr()
							}
							if handled {
								s.ints = vals
								for i, r := range s.presentRows {
									out[r] = query.Int64Cell(vals[i])
								}
								break
							}
						}
						vals, derr := v.DecodeInts(s.ints)
						if derr != nil {
							return finishErr()
						}
						s.ints = vals
						for i, r := range s.presentRows {
							out[r] = query.Int64Cell(vals[s.denseIdx[i]])
						}
					}
				case v.Kind() == storeio.RawStreamDictionary:
					entries, derr := v.DecodeDictionaryEntries(s.dictEntries)
					if derr != nil {
						return finishErr()
					}
					s.dictEntries = entries
					nDict := len(entries)
					s.dictCells = resizeSlice(s.dictCells, nDict)
					s.dictParsed = resizeSlice(s.dictParsed, nDict)
					clear(s.dictParsed)
					if mode == storeio.RawColAllPresent {
						if rows*4 <= v.Rows() {
							codes, cerr := v.DecodeSelectedDictionaryCodesInto(s.ints, s.keepIdx)
							if cerr != nil {
								return finishErr()
							}
							s.ints = codes
							for r := range rows {
								id := int(codes[r])
								if uint(id) >= uint(nDict) {
									return finishErr()
								}
								if s.dictParsed[id] == 0 {
									cell, perr := parseCWPTCell(entries[id], arena)
									if perr != nil {
										return finishErr()
									}
									s.dictCells[id] = cell
									s.dictParsed[id] = 1
								}
								out[r] = s.dictCells[id]
							}
						} else {
							codes, cerr := v.DecodeDictionaryCodes(s.ints)
							if cerr != nil {
								return finishErr()
							}
							s.ints = codes
							for r, lr := range s.keepIdx {
								id := int(codes[lr])
								if uint(id) >= uint(nDict) {
									return finishErr()
								}
								if s.dictParsed[id] == 0 {
									cell, perr := parseCWPTCell(entries[id], arena)
									if perr != nil {
										return finishErr()
									}
									s.dictCells[id] = cell
									s.dictParsed[id] = 1
								}
								out[r] = s.dictCells[id]
							}
						}
					} else {
						s.denseIdx = s.denseIdx[:0]
						s.presentRows = s.presentRows[:0]
						mc := denseMaskCursor{mask: colMask}
						for r, lr := range s.keepIdx {
							di, ok := mc.next(lr)
							if !ok {
								out[r] = query.NullCell()
								continue
							}
							s.denseIdx = append(s.denseIdx, di)
							s.presentRows = append(s.presentRows, r)
						}
						if len(s.denseIdx) == 0 {
							break
						}
						if len(s.denseIdx)*4 <= v.Rows() {
							codes, cerr := v.DecodeSelectedDictionaryCodesInto(s.ints, s.denseIdx)
							if cerr != nil {
								return finishErr()
							}
							s.ints = codes
							for i, r := range s.presentRows {
								id := int(codes[i])
								if uint(id) >= uint(nDict) {
									return finishErr()
								}
								if s.dictParsed[id] == 0 {
									cell, perr := parseCWPTCell(entries[id], arena)
									if perr != nil {
										return finishErr()
									}
									s.dictCells[id] = cell
									s.dictParsed[id] = 1
								}
								out[r] = s.dictCells[id]
							}
						} else {
							codes, cerr := v.DecodeDictionaryCodes(s.ints)
							if cerr != nil {
								return finishErr()
							}
							s.ints = codes
							for i, r := range s.presentRows {
								id := int(codes[s.denseIdx[i]])
								if uint(id) >= uint(nDict) {
									return finishErr()
								}
								if s.dictParsed[id] == 0 {
									cell, perr := parseCWPTCell(entries[id], arena)
									if perr != nil {
										return finishErr()
									}
									s.dictCells[id] = cell
									s.dictParsed[id] = 1
								}
								out[r] = s.dictCells[id]
							}
						}
					}
				case v.Kind() == storeio.RawStreamStructural || v.Kind() == storeio.RawStreamAlphabet:
					if mode == storeio.RawColAllPresent {
						for r, lr := range s.keepIdx {
							start := len(*arena)
							var ok bool
							*arena, ok = v.AppendRow(*arena, lr)
							if !ok {
								return finishErr()
							}
							end := len(*arena)
							cell, perr := parseCWPTCell((*arena)[start:end:end], arena)
							if perr != nil {
								return finishErr()
							}
							out[r] = cell
						}
					} else {
						mc := denseMaskCursor{mask: colMask}
						for r, lr := range s.keepIdx {
							di, ok := mc.next(lr)
							if !ok {
								out[r] = query.NullCell()
								continue
							}
							start := len(*arena)
							*arena, ok = v.AppendRow(*arena, di)
							if !ok {
								return finishErr()
							}
							end := len(*arena)
							cell, perr := parseCWPTCell((*arena)[start:end:end], arena)
							if perr != nil {
								return finishErr()
							}
							out[r] = cell
						}
					}
				default:
					return finishErr()
				}
				if limits.Bytes > 0 && len(*arena) > limits.Bytes {
					return finishErr()
				}
			}
			dst.CommitAppend(rows)
			continue
		}

		// Multi-shape frame (with optional skip or keepMask).
		sc := s.dec.ShapeCount()
		s.shapeNext = resizeSlice(s.shapeNext, sc)
		clear(s.shapeNext)
		denseSlots := sc * ncols
		s.shapeLastSR = resizeSlice(s.shapeLastSR, denseSlots)
		s.shapeDense = resizeSlice(s.shapeDense, denseSlots)
		clear(s.shapeLastSR)
		clear(s.shapeDense)
		skip := s.dec.SkipRows()
		for r := range skip {
			s.shapeNext[s.dec.RowShape(r)]++
		}
		totalLoop := rows
		if keepMask != nil {
			totalLoop = len(keepMask) * 8
		}
		emitted := 0
		for r := range totalLoop {
			if keepMask != nil && emitted >= rows {
				break
			}
			sh := s.dec.RowShape(skip + r)
			sr := s.shapeNext[sh]
			s.shapeNext[sh] = sr + 1
			if keepMask != nil && (keepMask[r>>3]>>(r&7))&1 == 0 {
				continue
			}
			dstRow := origLen + emitted
			emitted++
			for c := range ncols {
				v, mode, mask := s.dec.ShapeColumn(sh, c)
				switch mode {
				case storeio.RawColAbsent:
					cols[c][dstRow] = query.NullCell()
				case storeio.RawColAllPresent:
					start := len(*arena)
					var ok bool
					*arena, ok = v.AppendRow(*arena, sr)
					if !ok {
						return finishErr()
					}
					end := len(*arena)
					cell, perr := parseCWPTCell((*arena)[start:end:end], arena)
					if perr != nil {
						return finishErr()
					}
					cols[c][dstRow] = cell
				case storeio.RawColMasked:
					if (mask[sr>>3]>>(sr&7))&1 == 0 {
						cols[c][dstRow] = query.NullCell()
						continue
					}
					slot := sh*ncols + c
					dense := s.shapeDense[slot] + countMaskBitsRange(mask, s.shapeLastSR[slot], sr)
					s.shapeLastSR[slot] = sr + 1
					s.shapeDense[slot] = dense + 1
					start := len(*arena)
					var ok bool
					*arena, ok = v.AppendRow(*arena, dense)
					if !ok {
						return finishErr()
					}
					end := len(*arena)
					cell, perr := parseCWPTCell((*arena)[start:end:end], arena)
					if perr != nil {
						return finishErr()
					}
					cols[c][dstRow] = cell
				default:
					return finishErr()
				}
			}
			if limits.Bytes > 0 && len(*arena) > limits.Bytes {
				return finishErr()
			}
		}
		dst.CommitAppend(emitted)
	}
	return rem, nil
}

func (d *deccur) responseColumns(ws *ResponseDecodeWorkspace) []Column {
	n := int(d.uvarint32())
	// Each column takes at least a byte each for its name length and type.
	if n > maxColumns || n > len(d.b)/2 {
		d.fail(errImpossibleCount)
	}
	if n == 0 || d.bad() {
		return nil
	}
	var columns []Column
	if ws != nil && cap(ws.Columns) >= n {
		columns = ws.Columns[:n]
	} else {
		columns = make([]Column, n)
	}
	if ws != nil {
		ws.Columns = columns
	}
	b := d.b
	for i := range columns {
		if len(b) < 2 || int(b[0]) > len(b)-2 || b[0]|b[int(b[0])+1] >= 0x80 {
			d.b = b
			d.longColumns(columns[i:])
			return columns
		}
		n := int(b[0])
		columns[i] = Column{Name: byteview.String(b[1 : n+1]), TypeOID: int32(b[n+1])}
		b = b[n+2:]
	}
	d.b = b
	return columns
}

// EncodeSQLReadCWPTInto encodes a clean, overlay-free primary .vjc table scan
// straight into a ResponseRows frame carrying zero-transcode CWPT bytes
// (single-shape, masked union, or multi-shape) with zero allocations warm.
// Returns handled=false without modifying the result when the table has pending
// overlay writes, overflow values, unsupported encodings, or would exceed limit.
func EncodeSQLReadCWPTInto(
	dst []byte,
	names []string,
	table *durable.Table,
	pf *durable.ProjectionFilter,
	lower, upper []byte,
	limit int,
	ws *durable.RawStreamScratch,
) ([]byte, int, bool, error) {
	if table == nil || pf == nil || len(names) == 0 || ws == nil {
		return dst, 0, false, nil
	}
	limit = min(limit, maxFrameBody+5)
	b, err := beginSQLRead(dst, names, limit)
	if err != nil {
		return dst, 0, false, err
	}
	start := len(b)
	res, err := table.VisitRawColumnStreams(pf, lower, upper, false, nil, ws, func(frame durable.RawStreamFrame) error {
		var aerr error
		switch frame.Kind {
		case durable.RawFrameSingle:
			b, aerr = colwire.AppendPassthroughBatch(b, frame.Rows, frame.Streams)
		case durable.RawFrameMasked:
			b, aerr = colwire.AppendMaskedPassthroughBatch(b, frame.Rows, frame.Masked)
		case durable.RawFrameMultiShape:
			b, aerr = colwire.AppendMultiShapePassthroughBatch(b, frame.Multi)
		default:
			return errBadResultRows
		}
		if aerr != nil {
			return aerr
		}
		if len(b) > limit {
			return errSQLReadFrameBound
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, errSQLReadFrameBound) {
			return b[:start], 0, false, nil
		}
		return dst, 0, false, err
	}
	if !res.Handled {
		return b[:start], 0, false, nil
	}
	if res.Rows == 0 {
		b = append(b, emptyResult...)
	}
	out, err := finishSQLRead(b, res.Rows, nil, names, limit)
	if err != nil {
		return dst, 0, false, err
	}
	return out, res.Rows, true, nil
}

// longColumns decodes columns whose name lengths or types may take more than a
// byte.
func (d *deccur) longColumns(columns []Column) {
	for i := range columns {
		size := d.uvarint32()
		if uint64(size) > uint64(len(d.b)) {
			d.fail(errTruncated)
			return
		}
		name := d.b[:size]
		d.b = d.b[size:]
		columns[i] = Column{Name: byteview.String(name), TypeOID: int32(d.uvarint32())}
	}
}

// records decodes raw records into resp. Their fields borrow the frame.
func (d *deccur) records(resp *ShardResponse, ws *ResponseDecodeWorkspace) error {
	fields := len(resp.Columns)
	n := d.count(fields, maxRows) // a field occupies at least its null flag
	if d.bad() {
		return d.why
	}
	if fields == 0 && n != 0 {
		return errRowArity
	}
	if n == 0 {
		return nil
	}
	var cells []Cell
	if ws != nil {
		if cap(ws.Records) < n {
			ws.Records = make([][]Cell, n)
		}
		if cap(ws.Cells) < n*fields {
			ws.Cells = make([]Cell, n*fields)
		}
		ws.Records, ws.Cells = ws.Records[:n], ws.Cells[:n*fields]
		resp.Records, cells = ws.Records, ws.Cells
	} else {
		resp.Records, cells = make([][]Cell, n), make([]Cell, n*fields)
	}
	for i := range resp.Records {
		record := cells[i*fields : (i+1)*fields : (i+1)*fields]
		for j := range record {
			switch d.u8() {
			case 0:
				b := d.slice()
				record[j] = Cell{Bytes: b[:len(b):len(b)]}
			case 1:
				record[j] = Cell{Null: true}
			default:
				return errBadEnum
			}
		}
		if d.bad() {
			return d.why
		}
		resp.Records[i] = record
	}
	return nil
}

// carriesReadPosition reports whether a reply of kind k may name the applied
// log cut it was read from.
func (k ResponseKind) carriesReadPosition(final bool) bool {
	return k == ResponseRows || k == ResponseRecords || k == ResponseRowBatch && final
}

// ownResult copies the rest of cursor into a result that owns its bytes.
func ownResult(cursor query.Cursor, columns int) colwire.Rows {
	var run, rows colwire.Rows
	for {
		n, _ := cursor.NextRun(4096, nil)
		if n == 0 {
			return rows
		}
		run.SetRun(&cursor, columns, n)
		rows.AppendOwned(&run, n)
	}
}
