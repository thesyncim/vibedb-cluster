package replication

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/structuralfsst"
	"github.com/thesyncim/vibecodec/templatepage"
)

const (
	vcrUUIDTextLen       = 36
	vcrUUIDRawLen        = 16
	vcrUUIDCaseAllLower  = uint8(0)
	vcrUUIDCaseAllUpper  = uint8(1)
	vcrUUIDCaseMixedRows = uint8(2)

	vcrMinAdvancedBytes = 64
)

func encodeStringStream(dst []byte, cv *VCRColumnView, n int, scratch *VCRScratch) ([]byte, uint8, error) {
	// Reset only occupied dictionary slots in O(unique).
	for _, slotIdx := range scratch.dictUsed {
		scratch.dictSlots[slotIdx].used = 0
	}
	scratch.dictUsed = scratch.dictUsed[:0]
	scratch.dictSpans = scratch.dictSpans[:0]
	scratch.codes = slices.Grow(scratch.codes[:0], n)[:n]

	var firstStr []byte
	haveFirst := false
	allSame := true
	dictInit := false
	var prevStr []byte
	var prevCode uint32
	runs := 0
	rlePayloadBytes := 0
	rawBytes := 0
	nonNullBytes := 0
	nonNullCount := 0
	dictOK := true
	dictPayloadBytes := 0

	for r := range n {
		var s []byte
		isNull := cv.HasNulls && cv.IsNull(r)
		if isNull {
			if haveFirst {
				s = prevStr
			}
		} else {
			s = cv.Strs[r]
			if uint64(len(s)) > uint64(vcrMaxStrLen) {
				return dst, 0, ErrVCR1Limit
			}
			nonNullBytes += len(s)
			nonNullCount++
		}
		rawBytes += len(s)
		if !haveFirst {
			firstStr = s
			prevStr = s
			haveFirst = true
			runs = 1
			rlePayloadBytes = 8 + len(s)
			scratch.codes[r] = 0
			prevCode = 0
			continue
		}
		if bytes.Equal(s, prevStr) {
			scratch.codes[r] = prevCode
			continue
		}
		if allSame {
			allSame = false
			// Lazily insert firstStr as dict entry 0 once a second value appears.
			if _, ok := scratch.dictLookupInsert(cv, 0, firstStr); ok {
				dictInit = true
				dictPayloadBytes += len(firstStr)
			} else {
				dictOK = false
			}
		}
		runs++
		rlePayloadBytes += 8 + len(s)
		prevStr = s
		if dictOK && dictInit {
			prevDictLen := len(scratch.dictSpans)
			code, ok := scratch.dictLookupInsert(cv, r, s)
			if !ok {
				dictOK = false
			} else {
				scratch.codes[r] = code
				prevCode = code
				if len(scratch.dictSpans) > prevDictLen {
					dictPayloadBytes += len(s)
				}
			}
		}
	}

	if allSame {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(firstStr)))
		return append(dst, firstStr...), vcrStrEncConst, nil
	}

	// Raw size: offsets[(n+1)*4] + nonNullBytes (NULL rows emit 0 payload bytes).
	rawSize := (n+1)*4 + nonNullBytes
	// RLE size: runCount(4) + sum(runLen(4)+strLen(4)+len(s)).
	rleSize := 4 + rlePayloadBytes
	// Dict size: dictCount(4) + offsets[(dictCount+1)*4] + dictBytes + codeWidth(1) + packedCodes.
	dictCount := len(scratch.dictSpans)
	codeWidth := 0
	dictSize := math.MaxInt
	if dictOK && dictCount > 0 {
		codeWidth = bitWidth64(uint64(dictCount - 1))
		dictSize = 4 + (dictCount+1)*4 + dictPayloadBytes + 1 + packedBytes(n, codeWidth)
	}

	bestMode := vcrStrEncRaw
	bestSize := rawSize
	if dictSize < bestSize {
		bestMode = vcrStrEncDict
		bestSize = dictSize
	}
	if rleSize < bestSize {
		bestMode = vcrStrEncRLE
		bestSize = rleSize
	}

	// Candidate 1: binary 16-byte canonical UUIDs via vibecodec/structural.
	// Chosen only when strictly smaller than bestSize.
	if nonNullCount > 0 && 1+nonNullCount*vcrUUIDRawLen < bestSize {
		var ok bool
		scratch.candBuf, ok = encodeVCRUUIDCandidate(scratch.candBuf, cv, n, nonNullCount, bestSize)
		if ok {
			scratch.candBuf, scratch.bestBuf = scratch.bestBuf, scratch.candBuf
			bestMode = vcrStrEncUUID
			bestSize = len(scratch.bestBuf)
		}
	}

	// Candidates 2 & 3: VTP1 EncTemplate (vibecodec/templatepage) and VS v1 FSST
	// (vibecodec/structuralfsst). Gather non-null slice once and accept only when
	// strictly smaller than bestSize.
	if nonNullCount >= 2 && nonNullBytes >= vcrMinAdvancedBytes && bestSize > 24 {
		nonNullRows := scratch.collectNonNullStrs(cv, n, nonNullCount)
		if nonNullCount >= 4 && nonNullCount <= templatepage.MaxPageRows {
			if scratch.tplScratch == nil {
				scratch.tplScratch = new(templatepage.EncodeScratch)
			}
			page, ok, err := templatepage.EncodeIfSmallerWithScratch(
				scratch.candBuf[:0], nonNullRows, nil, bestSize, scratch.tplScratch,
			)
			if err == nil && ok && len(page) < bestSize {
				scratch.candBuf = page
				scratch.candBuf, scratch.bestBuf = scratch.bestBuf, scratch.candBuf
				bestMode = vcrStrEncTemplate
				bestSize = len(scratch.bestBuf)
			}
		}
		if scratch.fsstSc == nil {
			scratch.fsstSc = new(structuralfsst.Scratch)
		}
		if enc, ok := structuralfsst.EncodeBoundedInto(scratch.candBuf[:0], nonNullRows, bestSize, scratch.fsstSc); ok && len(enc) < bestSize {
			scratch.candBuf = enc
			scratch.candBuf, scratch.bestBuf = scratch.bestBuf, scratch.candBuf
			bestMode = vcrStrEncFSST
			bestSize = len(scratch.bestBuf)
		}
	}

	switch bestMode {
	case vcrStrEncUUID, vcrStrEncTemplate, vcrStrEncFSST:
		return append(dst, scratch.bestBuf...), bestMode, nil

	case vcrStrEncRLE:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		var cur []byte
		haveCur := false
		cnt := uint32(0)
		for r := range n {
			var s []byte
			if cv.HasNulls && cv.IsNull(r) {
				s = cur
			} else {
				s = cv.Strs[r]
			}
			if !haveCur {
				cur = s
				haveCur = true
				cnt = 1
				continue
			}
			if bytes.Equal(s, cur) {
				cnt++
				continue
			}
			dst = binary.LittleEndian.AppendUint32(dst, cnt)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
			dst = append(dst, cur...)
			cur = s
			cnt = 1
		}
		dst = binary.LittleEndian.AppendUint32(dst, cnt)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
		return append(dst, cur...), vcrStrEncRLE, nil

	case vcrStrEncDict:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(dictCount))
		var off uint32
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		for _, sp := range scratch.dictSpans {
			off += sp.len
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		for _, sp := range scratch.dictSpans {
			if cv.HasNulls && cv.IsNull(int(sp.off)) {
				// Representative row for initial NULL before first non-null is empty string.
				continue
			}
			dst = append(dst, cv.Strs[sp.off]...)
		}
		dst = append(dst, uint8(codeWidth))
		if codeWidth == 0 {
			return dst, vcrStrEncDict, nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		for r := range n {
			pack[r] = uint64(scratch.codes[r])
		}
		scratch.packBuf = pack
		return appendBitpacked(dst, pack, codeWidth), vcrStrEncDict, nil

	default:
		var off uint32
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		for r := range n {
			var s []byte
			if !cv.HasNulls || !cv.IsNull(r) {
				s = cv.Strs[r]
			}
			off += uint32(len(s))
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		for r := range n {
			if cv.HasNulls && cv.IsNull(r) {
				continue
			}
			dst = append(dst, cv.Strs[r]...)
		}
		return dst, vcrStrEncRaw, nil
	}
}

func (scratch *VCRScratch) dictLookupInsert(cv *VCRColumnView, row int, s []byte) (uint32, bool) {
	h := vcrFNV1a(s)
	mask := uint64(vcrDictHashSize - 1)
	pos := h & mask
	for {
		slot := &scratch.dictSlots[pos]
		if slot.used == 0 {
			if len(scratch.dictSpans) >= vcrMaxDictCount {
				return 0, false
			}
			idx := int32(len(scratch.dictSpans))
			scratch.dictSpans = append(scratch.dictSpans, vcrSpan{off: uint32(row), len: uint32(len(s))})
			slot.hash = h
			slot.entry = idx
			slot.used = 1
			scratch.dictUsed = append(scratch.dictUsed, uint16(pos))
			return uint32(idx), true
		}
		if slot.hash == h {
			sp := scratch.dictSpans[slot.entry]
			var existing []byte
			if !cv.HasNulls || !cv.IsNull(int(sp.off)) {
				existing = cv.Strs[sp.off]
			}
			if bytes.Equal(existing, s) {
				return uint32(slot.entry), true
			}
		}
		pos = (pos + 1) & mask
	}
}

func (cv *VCRColumnView) fillStrRun(start, end int, val []byte) {
	if cv.HasNulls {
		for r := start; r < end; r++ {
			if cv.IsNull(r) {
				cv.Strs[r] = nil
			} else {
				cv.Strs[r] = val
			}
		}
		return
	}
	for r := start; r < end; r++ {
		cv.Strs[r] = val
	}
}

func (cv *VCRColumnView) decodeStringStream(src []byte, encMode uint8, n int, scratch *VCRScratch) error {
	switch encMode {
	case vcrStrEncConst:
		if len(src) < 4 {
			return ErrVCR1Corrupt
		}
		ln := binary.LittleEndian.Uint32(src[0:4])
		if uint64(ln) > uint64(vcrMaxStrLen) || uint64(4)+uint64(ln) != uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		cv.fillStrRun(0, n, src[4:4+ln:4+ln])
		return nil

	case vcrStrEncRLE:
		if len(src) < 4 {
			return ErrVCR1Corrupt
		}
		runs := binary.LittleEndian.Uint32(src[0:4])
		if uint64(runs) > uint64(n) {
			return ErrVCR1Corrupt
		}
		pos := 4
		out := 0
		for range runs {
			if uint64(pos)+8 > uint64(len(src)) {
				return ErrVCR1Corrupt
			}
			cnt := binary.LittleEndian.Uint32(src[pos : pos+4])
			ln := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
			pos += 8
			if cnt == 0 || uint64(out)+uint64(cnt) > uint64(n) ||
				uint64(ln) > uint64(vcrMaxStrLen) || uint64(pos)+uint64(ln) > uint64(len(src)) {
				return ErrVCR1Corrupt
			}
			val := src[pos : pos+int(ln) : pos+int(ln)]
			pos += int(ln)
			cv.fillStrRun(out, out+int(cnt), val)
			out += int(cnt)
		}
		if out != n || pos != len(src) {
			return ErrVCR1Corrupt
		}
		return nil

	case vcrStrEncDict:
		if len(src) < 4 {
			return ErrVCR1Corrupt
		}
		dictCount := binary.LittleEndian.Uint32(src[0:4])
		if dictCount == 0 || dictCount > vcrMaxDictCount {
			return ErrVCR1Corrupt
		}
		offBytes := uint64(dictCount+1) * 4
		if uint64(4)+offBytes > uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		offSec := src[4 : 4+int(offBytes)]
		totalDictBytes := binary.LittleEndian.Uint32(offSec[dictCount*4 : dictCount*4+4])
		dictStart := uint64(4) + offBytes
		if dictStart+uint64(totalDictBytes)+1 > uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		dictData := src[dictStart : dictStart+uint64(totalDictBytes)]
		scratch.dictSpans = slices.Grow(scratch.dictSpans[:0], int(dictCount))[:int(dictCount)]
		if err := parseVCRStrOffsets(offSec, int(dictCount), totalDictBytes, scratch.dictSpans); err != nil {
			return err
		}
		widthPos := int(dictStart + uint64(totalDictBytes))
		codeWidth := int(src[widthPos])
		if codeWidth != bitWidth64(uint64(dictCount-1)) {
			return ErrVCR1Corrupt
		}
		packed := src[widthPos+1:]
		if codeWidth == 0 {
			if len(packed) != 0 {
				return ErrVCR1Corrupt
			}
			sp := scratch.dictSpans[0]
			cv.fillStrRun(0, n, dictData[sp.off:sp.off+sp.len:sp.off+sp.len])
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		if err := unpackBitpacked(pack, packed, codeWidth); err != nil {
			return err
		}
		scratch.packBuf = pack
		for r := range n {
			if cv.HasNulls && cv.IsNull(r) {
				cv.Strs[r] = nil
				continue
			}
			code := pack[r]
			if code >= uint64(dictCount) {
				return ErrVCR1Corrupt
			}
			sp := scratch.dictSpans[code]
			cv.Strs[r] = dictData[sp.off : sp.off+sp.len : sp.off+sp.len]
		}
		return nil

	case vcrStrEncUUID:
		return cv.decodeUUIDStream(src, n, scratch)

	case vcrStrEncTemplate:
		return cv.decodeTemplateStream(src, n, scratch)

	case vcrStrEncFSST:
		return cv.decodeFSSTStream(src, n, scratch)

	case vcrStrEncRaw:
		offBytes := uint64(n+1) * 4
		if offBytes > uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		offSec := src[0:int(offBytes)]
		rawBytes := src[int(offBytes):]
		rawLen := uint32(len(rawBytes))
		if err := parseVCRStrOffsets(offSec, n, rawLen, nil); err != nil {
			return err
		}
		prevOff := uint32(0)
		for r := range n {
			endOff := binary.LittleEndian.Uint32(offSec[(r+1)*4 : (r+2)*4])
			if cv.HasNulls && cv.IsNull(r) {
				cv.Strs[r] = nil
			} else {
				cv.Strs[r] = rawBytes[prevOff:endOff:endOff]
			}
			prevOff = endOff
		}
		if prevOff != rawLen {
			return ErrVCR1Corrupt
		}
		return nil

	default:
		return ErrVCR1Corrupt
	}
}

func (scratch *VCRScratch) collectNonNullStrs(cv *VCRColumnView, n, nonNullCount int) [][]byte {
	rows := slices.Grow(scratch.nonNullBuf[:0], nonNullCount)[:nonNullCount]
	if !cv.HasNulls {
		copy(rows, cv.Strs[:n])
	} else {
		k := 0
		for r := range n {
			if cv.IsNull(r) {
				continue
			}
			rows[k] = cv.Strs[r]
			k++
		}
	}
	scratch.nonNullBuf = rows
	return rows
}

func (cv *VCRColumnView) countNonNull(n int) int {
	if !cv.HasNulls {
		return n
	}
	nonNull := n
	for r := range n {
		if cv.IsNull(r) {
			nonNull--
		}
	}
	return nonNull
}

// encodeVCRUUIDCandidate encodes all non-null rows as canonical 16-byte UUIDs
// via structural.ParseUUIDStrict. Case is preserved losslessly (all-lower,
// all-upper, or 1-bit/non-null-row bitmap for mixed-case rows). Mixed case
// within a single row is declined. Output is accepted only if strictly smaller
// than bestSize.
func encodeVCRUUIDCandidate(dst []byte, cv *VCRColumnView, n, nonNull, bestSize int) ([]byte, bool) {
	firstChecked := false
	for r := range n {
		if cv.HasNulls && cv.IsNull(r) {
			continue
		}
		s := cv.Strs[r]
		if len(s) != vcrUUIDTextLen {
			return dst, false
		}
		if !firstChecked {
			if s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
				return dst, false
			}
			firstChecked = true
		}
	}
	maxMaskLen := (nonNull + 7) >> 3
	needMax := 1 + maxMaskLen + nonNull*vcrUUIDRawLen
	out := slices.Grow(dst[:0], needMax)[:needMax]
	mask := out[1 : 1+maxMaskLen]
	clear(mask)
	rawOff := 1 + maxMaskLen
	var raw16 [vcrUUIDRawLen]byte
	anyLower := false
	anyUpper := false
	k := 0
	for r := range n {
		if cv.HasNulls && cv.IsNull(r) {
			continue
		}
		s := cv.Strs[r]
		upper, ok := structural.ParseUUIDStrict(raw16[:], s)
		if !ok {
			return out, false
		}
		if upper {
			anyUpper = true
			mask[k>>3] |= 1 << (uint(k) & 7)
		} else if !anyLower {
			for _, c := range s {
				if c >= 'a' && c <= 'f' {
					anyLower = true
					break
				}
			}
		}
		copy(out[rawOff:rawOff+vcrUUIDRawLen], raw16[:])
		rawOff += vcrUUIDRawLen
		k++
	}
	switch {
	case anyLower && anyUpper:
		if needMax >= bestSize {
			return out, false
		}
		out[0] = vcrUUIDCaseMixedRows
		return out, true
	case anyUpper:
		out[0] = vcrUUIDCaseAllUpper
		copy(out[1:], out[1+maxMaskLen:])
		return out[:1+nonNull*vcrUUIDRawLen], true
	default:
		out[0] = vcrUUIDCaseAllLower
		copy(out[1:], out[1+maxMaskLen:])
		return out[:1+nonNull*vcrUUIDRawLen], true
	}
}

func (cv *VCRColumnView) decodeUUIDStream(src []byte, n int, scratch *VCRScratch) error {
	nonNull := cv.countNonNull(n)
	if nonNull <= 0 || len(src) < 1 {
		return ErrVCR1Corrupt
	}
	mode := src[0]
	if mode > vcrUUIDCaseMixedRows {
		return ErrVCR1Corrupt
	}
	maskLen := 0
	if mode == vcrUUIDCaseMixedRows {
		maskLen = (nonNull + 7) >> 3
	}
	wantLen := uint64(1) + uint64(maskLen) + uint64(nonNull)*vcrUUIDRawLen
	if wantLen != uint64(len(src)) {
		return ErrVCR1Corrupt
	}
	var mask []byte
	if maskLen > 0 {
		mask = src[1 : 1+maskLen]
		if rem := uint(nonNull) & 7; rem != 0 {
			if mask[maskLen-1]>>rem != 0 {
				return ErrVCR1Corrupt
			}
		}
	}
	raw := src[1+maskLen:]
	base := len(scratch.strArena)
	arena := slices.Grow(scratch.strArena, nonNull*vcrUUIDTextLen)
	k := 0
	for r := range n {
		if cv.HasNulls && cv.IsNull(r) {
			cv.Strs[r] = nil
			continue
		}
		upper := mode == vcrUUIDCaseAllUpper ||
			(mode == vcrUUIDCaseMixedRows && (mask[k>>3]>>(uint(k)&7))&1 != 0)
		arena = structural.FormatUUID(arena, raw[k*vcrUUIDRawLen:(k+1)*vcrUUIDRawLen], upper)
		k++
	}
	scratch.strArena = arena
	pos := base
	for r := range n {
		if cv.HasNulls && cv.IsNull(r) {
			continue
		}
		cv.Strs[r] = arena[pos : pos+vcrUUIDTextLen : pos+vcrUUIDTextLen]
		pos += vcrUUIDTextLen
	}
	return nil
}

func (cv *VCRColumnView) decodeTemplateStream(src []byte, n int, scratch *VCRScratch) error {
	nonNull := cv.countNonNull(n)
	if nonNull <= 0 || nonNull > templatepage.MaxPageRows {
		return ErrVCR1Corrupt
	}
	if scratch.tplPage == nil {
		scratch.tplPage = new(templatepage.Page)
	}
	if err := templatepage.OpenInto(scratch.tplPage, src); err != nil {
		return ErrVCR1Corrupt
	}
	if scratch.tplPage.RowCount() != nonNull || scratch.tplPage.NullCount() != 0 {
		return ErrVCR1Corrupt
	}
	base := len(scratch.strArena)
	tailCap := cap(scratch.strArena) - base
	tail, rows, err := scratch.tplPage.DecodeAllInto(scratch.strArena[base:base], scratch.tplRows)
	scratch.tplRows = rows
	if err != nil {
		return ErrVCR1Corrupt
	}
	if len(rows) != nonNull {
		return ErrVCR1Corrupt
	}
	if cap(tail) != tailCap {
		// Cold-call reallocation on tail: reuse tail directly when base==0,
		// otherwise grow strArena so warm decodes run with 0 allocs/op.
		if base == 0 {
			scratch.strArena = tail
		} else {
			scratch.strArena = slices.Grow(scratch.strArena, len(tail))[:base+len(tail)]
		}
	} else {
		scratch.strArena = scratch.strArena[:base+len(tail)]
	}
	k := 0
	for r := range n {
		if cv.HasNulls && cv.IsNull(r) {
			cv.Strs[r] = nil
			continue
		}
		s := rows[k]
		if uint64(len(s)) > uint64(vcrMaxStrLen) {
			return ErrVCR1Corrupt
		}
		cv.Strs[r] = s[:len(s):len(s)]
		k++
	}
	return nil
}

func (cv *VCRColumnView) decodeFSSTStream(src []byte, n int, scratch *VCRScratch) error {
	nonNull := cv.countNonNull(n)
	if nonNull <= 0 {
		return ErrVCR1Corrupt
	}
	if scratch.fsstCol == nil {
		scratch.fsstCol = new(structuralfsst.Column)
	}
	if err := structuralfsst.OpenInto(scratch.fsstCol, src); err != nil {
		return ErrVCR1Corrupt
	}
	if scratch.fsstCol.Kind() != structuralfsst.StructuralFSST || scratch.fsstCol.Rows() != nonNull {
		return ErrVCR1Corrupt
	}
	ends := slices.Grow(scratch.strEnds[:0], nonNull)[:nonNull]
	base := len(scratch.strArena)
	arena := scratch.strArena
	for k := range nonNull {
		start := len(arena)
		var err error
		arena, err = scratch.fsstCol.DecodeRow(arena, k)
		if err != nil {
			return ErrVCR1Corrupt
		}
		if uint64(len(arena)-start) > uint64(vcrMaxStrLen) || len(arena)-base > vcrMaxDecodedColBytes {
			return ErrVCR1Corrupt
		}
		ends[k] = len(arena)
	}
	scratch.strArena = arena
	scratch.strEnds = ends
	prev := base
	k := 0
	for r := range n {
		if cv.HasNulls && cv.IsNull(r) {
			cv.Strs[r] = nil
			continue
		}
		end := ends[k]
		cv.Strs[r] = arena[prev:end:end]
		prev = end
		k++
	}
	return nil
}

func parseVCRStrOffsets(offSec []byte, count int, dataLen uint32, spans []vcrSpan) error {
	if binary.LittleEndian.Uint32(offSec[0:4]) != 0 {
		return ErrVCR1Corrupt
	}
	prev := uint32(0)
	for i := range count {
		end := binary.LittleEndian.Uint32(offSec[(i+1)*4 : (i+2)*4])
		if end < prev || end > dataLen || uint64(end-prev) > uint64(vcrMaxStrLen) {
			return ErrVCR1Corrupt
		}
		if spans != nil {
			spans[i] = vcrSpan{off: prev, len: end - prev}
		}
		prev = end
	}
	return nil
}

func vcrFNV1a(b []byte) uint64 {
	const (
		seed  = 0x9e3779b97f4a7c15
		prime = 0xbf58476d1ce4e5b9
	)
	h := uint64(seed) ^ uint64(len(b))*prime
	for len(b) >= 8 {
		h ^= binary.LittleEndian.Uint64(b)
		h *= prime
		h ^= h >> 31
		b = b[8:]
	}
	if len(b) >= 4 {
		h ^= uint64(binary.LittleEndian.Uint32(b))
		h *= prime
		b = b[4:]
	}
	for _, c := range b {
		h ^= uint64(c)
		h *= prime
	}
	return h ^ (h >> 32)
}
