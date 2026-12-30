package colwire

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// Additional CWPT v1 flags for union-shape (masked) and multi-shape leaves.
// Legacy flags==0 frames are completely unchanged byte-for-byte.
//
// When flags == passthroughFlagMasked:
//
//	col = kind(u8) | subkind(u8) | maskMode(u8) | reserved(u8=0) | raw_len(u32) |
//	      [present_mask((rows+7)/8)] | raw(raw_len)
//
// When flags == passthroughFlagMultiShape:
//
//	meta       = shapeCount(u16) | shapeWidth(u8) | reserved(u8=0) |
//	             shapeCodesLen(u32) | shapeCodes(shapeCodesLen) |
//	             shapeRows[shapeCount](u32 each)
//	streams    = for s in 0..shapeCount-1, for c in 0..cols-1: masked col entry
const (
	passthroughFlagMasked     = 1 << 0
	passthroughFlagMultiShape = 1 << 1
	passthroughMaskedColHdr   = 8
	passthroughMultiMetaHdr   = 8
)

// AppendMaskedPassthroughBatch appends one CRC32C-protected CWPT frame carrying
// union-shape masked raw column streams (AllPresent, Masked, or AllAbsent).
// Zero heap allocations when dst has capacity.
func AppendMaskedPassthroughBatch(dst []byte, rows int, cols []storeio.RawMaskedColumnStream) ([]byte, error) {
	if rows < 0 || uint64(rows) > math.MaxUint32 || len(cols) > math.MaxUint16 {
		return dst, ErrCorrupt
	}
	maskBytes := (rows + 7) / 8
	bodyLen := uint64(0)
	for i := range cols {
		step, err := maskedColEncodedLen(&cols[i], rows, maskBytes)
		if err != nil || bodyLen > math.MaxUint32-step {
			return dst, ErrCorrupt
		}
		bodyLen += step
	}
	dst, start, pos := beginPassthroughFrame(dst, passthroughFlagMasked, len(cols), rows, bodyLen)
	for i := range cols {
		pos = encodeMaskedCol(dst, pos, &cols[i])
	}
	return finishPassthroughFrame(dst, start, int(bodyLen)), nil
}

// AppendMultiShapePassthroughBatch appends one CRC32C-protected CWPT frame
// carrying per-shape raw column streams for a multi-shape, overflow-free leaf.
// Zero heap allocations when dst has capacity.
func AppendMultiShapePassthroughBatch(dst []byte, batch storeio.RawMultiShapeBatch) ([]byte, error) {
	if batch.Rows <= 0 || uint64(batch.Rows) > math.MaxUint32 ||
		batch.Cols <= 0 || batch.Cols > math.MaxUint16 ||
		batch.ShapeCount < 2 || batch.ShapeCount > math.MaxUint16 ||
		len(batch.ShapeRows) != batch.ShapeCount ||
		len(batch.Streams) != batch.ShapeCount*batch.Cols {
		return dst, ErrCorrupt
	}
	wantWidth := bits.Len(uint(batch.ShapeCount - 1))
	if int(batch.ShapeWidth) != wantWidth || wantWidth > 16 {
		return dst, ErrCorrupt
	}
	wantCodeBytes := (batch.Rows*wantWidth + 7) / 8
	if len(batch.ShapeCodes) != wantCodeBytes {
		return dst, ErrCorrupt
	}
	bodyLen := uint64(passthroughMultiMetaHdr) + uint64(len(batch.ShapeCodes)) + uint64(batch.ShapeCount)*4
	rowSum := uint64(0)
	for s := range batch.ShapeCount {
		sr := batch.ShapeRows[s]
		if sr <= 0 || sr > batch.Rows {
			return dst, ErrCorrupt
		}
		rowSum += uint64(sr)
		maskBytes := (sr + 7) / 8
		base := s * batch.Cols
		for c := range batch.Cols {
			step, err := maskedColEncodedLen(&batch.Streams[base+c], sr, maskBytes)
			if err != nil || bodyLen > math.MaxUint32-step {
				return dst, ErrCorrupt
			}
			bodyLen += step
		}
	}
	if rowSum != uint64(batch.Rows) || bodyLen > math.MaxUint32 {
		return dst, ErrCorrupt
	}

	dst, start, pos := beginPassthroughFrame(dst, passthroughFlagMultiShape, batch.Cols, batch.Rows, bodyLen)
	binary.LittleEndian.PutUint16(dst[pos:pos+2], uint16(batch.ShapeCount))
	dst[pos+2] = batch.ShapeWidth
	dst[pos+3] = 0
	binary.LittleEndian.PutUint32(dst[pos+4:pos+8], uint32(len(batch.ShapeCodes)))
	pos += passthroughMultiMetaHdr
	pos += copy(dst[pos:], batch.ShapeCodes)
	for s := range batch.ShapeCount {
		binary.LittleEndian.PutUint32(dst[pos:pos+4], uint32(batch.ShapeRows[s]))
		pos += 4
	}
	for i := range batch.Streams {
		pos = encodeMaskedCol(dst, pos, &batch.Streams[i])
	}
	return finishPassthroughFrame(dst, start, int(bodyLen)), nil
}

func maskedColEncodedLen(c *storeio.RawMaskedColumnStream, shapeRows, maskBytes int) (uint64, error) {
	switch c.MaskMode {
	case storeio.RawColAbsent:
		if len(c.Stream.Raw) != 0 || len(c.Present) != 0 {
			return 0, ErrCorrupt
		}
		return passthroughMaskedColHdr, nil
	case storeio.RawColAllPresent:
		if c.Stream.Kind < storeio.RawStreamFOR || c.Stream.Kind > storeio.RawStreamCrossFD ||
			c.Stream.Rows != shapeRows || len(c.Stream.Raw) == 0 || len(c.Present) != 0 ||
			uint64(len(c.Stream.Raw)) > math.MaxUint32 {
			return 0, ErrCorrupt
		}
		return uint64(passthroughMaskedColHdr) + uint64(len(c.Stream.Raw)), nil
	case storeio.RawColMasked:
		if c.Stream.Kind < storeio.RawStreamFOR || c.Stream.Kind > storeio.RawStreamCrossFD ||
			c.Stream.Rows <= 0 || c.Stream.Rows > shapeRows || len(c.Stream.Raw) == 0 ||
			len(c.Present) != maskBytes || uint64(len(c.Stream.Raw)) > math.MaxUint32 {
			return 0, ErrCorrupt
		}
		return uint64(passthroughMaskedColHdr) + uint64(maskBytes) + uint64(len(c.Stream.Raw)), nil
	default:
		return 0, ErrCorrupt
	}
}

func encodeMaskedCol(dst []byte, pos int, c *storeio.RawMaskedColumnStream) int {
	dst[pos] = byte(c.Stream.Kind)
	dst[pos+1] = c.Stream.SubKind
	dst[pos+2] = byte(c.MaskMode)
	dst[pos+3] = 0
	binary.LittleEndian.PutUint32(dst[pos+4:pos+8], uint32(len(c.Stream.Raw)))
	pos += passthroughMaskedColHdr
	if c.MaskMode == storeio.RawColMasked {
		pos += copy(dst[pos:], c.Present)
	}
	if len(c.Stream.Raw) != 0 {
		pos += copy(dst[pos:], c.Stream.Raw)
	}
	return pos
}

func countBitsRange(mask []byte, start, end int) int {
	if start >= end {
		return 0
	}
	sb := start >> 3
	eb := end >> 3
	if sb == eb {
		lo := byte(0xff << uint(start&7))
		hi := byte((1 << uint(end&7)) - 1)
		return bits.OnesCount8(mask[sb] & lo & hi)
	}
	count := bits.OnesCount8(mask[sb] >> uint(start&7))
	for i := sb + 1; i < eb; i++ {
		count += bits.OnesCount8(mask[i])
	}
	if rem := uint(end & 7); rem != 0 {
		count += bits.OnesCount8(mask[eb] & byte((1<<rem)-1))
	}
	return count
}

func popcountValidMask(mask []byte, rows int) (int, bool) {
	if rows <= 0 || len(mask) != (rows+7)/8 {
		return 0, false
	}
	if tail := uint(rows & 7); tail != 0 {
		if mask[len(mask)-1]>>tail != 0 {
			return 0, false
		}
	}
	pop := countSetBits(mask)
	if pop <= 0 || pop > rows {
		return 0, false
	}
	return pop, true
}

func readPackedBitsU16(src []byte, bit, width int) uint16 {
	bi := bit >> 3
	shift := uint(bit & 7)
	switch width {
	case 1:
		return uint16((src[bi] >> shift) & 1)
	case 2:
		return uint16((src[bi] >> shift) & 3)
	case 4:
		return uint16((src[bi] >> shift) & 0x0f)
	case 8:
		return uint16(src[bi])
	}
	if bi+4 <= len(src) {
		return uint16((binary.LittleEndian.Uint32(src[bi:]) >> shift) & ((uint32(1) << uint(width)) - 1))
	}
	var v uint32
	written := 0
	for width > 0 {
		bi = bit >> 3
		s := bit & 7
		take := min(width, 8-s)
		mask := byte((1 << take) - 1)
		v |= uint32((src[bi]>>s)&mask) << written
		written += take
		bit += take
		width -= take
	}
	return uint16(v)
}

// mapDenseOrdinalsInPlace maps strictly ascending dense ordinals in dst to
// ascending leaf row indices using LSB-first presence bitmap mask, in place
// with zero allocations.
func mapDenseOrdinalsInPlace(dst []uint32, mask []byte) {
	if len(dst) == 0 {
		return
	}
	out := 0
	denseBase := 0
	rowBase := 0
	for off := 0; off < len(mask) && out < len(dst); off += 8 {
		var w uint64
		if off+8 <= len(mask) {
			w = binary.LittleEndian.Uint64(mask[off:])
		} else {
			for j := off; j < len(mask); j++ {
				w |= uint64(mask[j]) << uint((j-off)*8)
			}
		}
		pop := bits.OnesCount64(w)
		if int(dst[out]) >= denseBase+pop {
			denseBase += pop
			rowBase += 64
			continue
		}
		d := denseBase
		for w != 0 && out < len(dst) {
			tz := bits.TrailingZeros64(w)
			if d == int(dst[out]) {
				dst[out] = uint32(rowBase + tz)
				out++
			}
			d++
			w &= w - 1
		}
		denseBase += pop
		rowBase += 64
	}
}

// shapeCodeAt returns the packed shape code for row r given bit width w.
func shapeCodeAt(shapeCodes []byte, r, width int) uint16 {
	switch width {
	case 1:
		return uint16((shapeCodes[r>>3] >> uint(r&7)) & 1)
	case 2:
		return uint16((shapeCodes[r>>2] >> uint((r&3)*2)) & 3)
	case 4:
		return uint16((shapeCodes[r>>1] >> uint((r&1)*4)) & 0x0f)
	case 8:
		return uint16(shapeCodes[r])
	default:
		return readPackedBitsU16(shapeCodes, r*width, width)
	}
}

// mapShapeOrdinalsToRowsInto appends leaf row indices corresponding to sorted
// per-shape ordinals in shapeOrds (for shape target) into dst, returning the
// updated dst. Zero heap allocations.
func mapShapeOrdinalsToRowsInto(dst, shapeOrds []uint32, shapeCodes []byte, width int, rows int, target int) []uint32 {
	if len(shapeOrds) == 0 {
		return dst
	}
	want := uint16(target)
	ord := 0
	out := 0
	for r := range rows {
		if shapeCodeAt(shapeCodes, r, width) != want {
			continue
		}
		if ord == int(shapeOrds[out]) {
			dst = append(dst, uint32(r))
			out++
			if out == len(shapeOrds) {
				return dst
			}
		}
		ord++
	}
	return dst
}

// DecodeStructuralColumnInto copies column col's already-validated
// StructuralColumn into dst with zero heap allocations.
func (d *PassthroughDecoder) DecodeStructuralColumnInto(col int, dst *storeio.StructuralColumn) error {
	if d.multiShape || col < 0 || col >= len(d.cols) {
		return ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return ErrCorrupt
	}
	if err := d.cols[col].DecodeStructuralColumnInto(dst); err != nil {
		return ErrCorrupt
	}
	return nil
}

func (d *PassthroughDecoder) hasFrameSelection() bool {
	return d.keepMask != nil || d.skipRows > 0 || d.rows != d.physRows
}

func (d *PassthroughDecoder) applyFrameSelection(dst []uint32) []uint32 {
	if len(dst) == 0 || !d.hasFrameSelection() {
		return dst
	}
	if d.keepMask != nil {
		mask := d.keepMask
		out := 0
		for _, r := range dst {
			if int(r) < d.physRows && (mask[r>>3]>>(r&7))&1 != 0 {
				dst[out] = r
				out++
			}
		}
		return dst[:out]
	}
	lo := uint32(d.skipRows)
	hi := uint32(d.skipRows + d.rows)
	out := 0
	for _, r := range dst {
		if r >= lo && r < hi {
			dst[out] = r
			out++
		}
	}
	return dst[:out]
}

func (d *PassthroughDecoder) countCol(
	col int,
	countFn func(v *storeio.RawStreamView) (int, error),
	filterFn func(v *storeio.RawStreamView, out []uint32) ([]uint32, error),
) (int, error) {
	if col < 0 || col >= d.numCols {
		return 0, ErrCorrupt
	}
	if d.hasFrameSelection() && filterFn != nil {
		var err error
		d.countScratch, err = d.filterColInto(col, d.countScratch[:0], filterFn)
		if err != nil {
			return 0, err
		}
		return len(d.countScratch), nil
	}
	if d.multiShape {
		total := 0
		for s := range d.shapeCount {
			idx := s*d.numCols + col
			if d.colMaskModes[idx] == storeio.RawColAbsent {
				continue
			}
			n, err := countFn(&d.cols[idx])
			if err != nil {
				return 0, ErrCorrupt
			}
			total += n
		}
		return total, nil
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return 0, nil
	}
	n, err := countFn(&d.cols[col])
	if err != nil {
		return 0, ErrCorrupt
	}
	return n, nil
}

func (d *PassthroughDecoder) filterColInto(
	col int,
	dst []uint32,
	fn func(v *storeio.RawStreamView, out []uint32) ([]uint32, error),
) ([]uint32, error) {
	if col < 0 || col >= d.numCols {
		return dst[:0], ErrCorrupt
	}
	if d.multiShape {
		return d.filterMultiShapeInto(col, dst, fn)
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return dst[:0], nil
	}
	dst, err := fn(&d.cols[col], dst)
	if err != nil {
		return dst[:0], ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColMasked {
		mapDenseOrdinalsInPlace(dst, d.colMasks[col])
	}
	if d.hasFrameSelection() {
		dst = d.applyFrameSelection(dst)
	}
	return dst, nil
}

// CountIntRange counts emitted rows with column col in [lo, hi] directly on compressed
// wire bytes (supporting unmasked, masked union, and multi-shape frames).
func (d *PassthroughDecoder) CountIntRange(col int, lo, hi int64) (int, error) {
	return d.countCol(col, func(v *storeio.RawStreamView) (int, error) {
		return v.CountIntRange(lo, hi)
	}, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterIntRangeInto(out, lo, hi)
	})
}

// FilterIntRangeInto appends ascending physical row indices (within the frame
// selection) with column col in [lo, hi] directly into dst[:0] (zero allocs warm).
func (d *PassthroughDecoder) FilterIntRangeInto(col int, dst []uint32, lo, hi int64) ([]uint32, error) {
	return d.filterColInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterIntRangeInto(out, lo, hi)
	})
}

// CountTimestampRange counts emitted rows with StructuralTimestamp column col in the
// given nanosecond interval directly on compressed wire bytes.
func (d *PassthroughDecoder) CountTimestampRange(col int, loNanos, hiNanos int64, loIncl, hiIncl bool) (int, error) {
	return d.countCol(col, func(v *storeio.RawStreamView) (int, error) {
		return v.CountTimestampRange(loNanos, hiNanos, loIncl, hiIncl)
	}, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterTimestampRangeInto(out, loNanos, hiNanos, loIncl, hiIncl)
	})
}

// FilterTimestampRangeInto appends ascending physical row indices (within the
// frame selection) whose timestamp column col falls in the given nanosecond interval.
func (d *PassthroughDecoder) FilterTimestampRangeInto(col int, dst []uint32, loNanos, hiNanos int64, loIncl, hiIncl bool) ([]uint32, error) {
	return d.filterColInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterTimestampRangeInto(out, loNanos, hiNanos, loIncl, hiIncl)
	})
}

// CountDictEq counts emitted rows whose dictionary column col exactly equals needle.
func (d *PassthroughDecoder) CountDictEq(col int, needle []byte) (int, error) {
	return d.countCol(col, func(v *storeio.RawStreamView) (int, error) {
		return v.CountDictEq(needle)
	}, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterDictEqInto(out, needle)
	})
}

// FilterDictEqInto appends ascending physical row indices (within the frame
// selection) whose dictionary column col exactly equals needle directly into dst[:0].
func (d *PassthroughDecoder) FilterDictEqInto(col int, dst []uint32, needle []byte) ([]uint32, error) {
	return d.filterColInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterDictEqInto(out, needle)
	})
}

// FilterDictInInto appends ascending physical row indices (within the frame
// selection) whose dictionary column col matches any element in needles.
func (d *PassthroughDecoder) FilterDictInInto(col int, dst []uint32, needles [][]byte, scratch []uint64) ([]uint32, []uint64, error) {
	dst, err := d.filterColInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		var e error
		out, scratch, e = v.FilterDictInInto(out, needles, scratch)
		return out, e
	})
	return dst, scratch, err
}

// CountIPEq counts emitted rows whose binary IP column col equals addr[:size].
func (d *PassthroughDecoder) CountIPEq(col int, addr [16]byte, size uint8) (int, error) {
	return d.countCol(col, func(v *storeio.RawStreamView) (int, error) {
		return v.CountIPEq(addr, size)
	}, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterIPEqInto(out, addr, size)
	})
}

// FilterIPEqInto appends ascending physical row indices (within the frame
// selection) whose binary IP column col equals addr[:size] directly into dst[:0].
func (d *PassthroughDecoder) FilterIPEqInto(col int, dst []uint32, addr [16]byte, size uint8) ([]uint32, error) {
	return d.filterColInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterIPEqInto(out, addr, size)
	})
}

// CountUUIDEq counts emitted rows whose binary UUID column col equals uuid.
func (d *PassthroughDecoder) CountUUIDEq(col int, uuid [16]byte) (int, error) {
	return d.countCol(col, func(v *storeio.RawStreamView) (int, error) {
		return v.CountUUIDEq(uuid)
	}, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterUUIDEqInto(out, uuid)
	})
}

// FilterUUIDEqInto appends ascending physical row indices (within the frame
// selection) whose binary UUID column col equals uuid directly into dst[:0].
func (d *PassthroughDecoder) FilterUUIDEqInto(col int, dst []uint32, uuid [16]byte) ([]uint32, error) {
	return d.filterColInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterUUIDEqInto(out, uuid)
	})
}

// CountALPDecimalRange counts emitted rows whose StructuralALP exact JSON decimal
// column col lies in [lo, hi] directly on compressed wire bytes.
func (d *PassthroughDecoder) CountALPDecimalRange(col int, lo, hi storeio.ALPDecimal, loIncl, hiIncl bool) (int, error) {
	return d.countCol(col, func(v *storeio.RawStreamView) (int, error) {
		return v.CountALPDecimalRange(lo, hi, loIncl, hiIncl)
	}, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterALPDecimalRangeInto(out, lo, hi, loIncl, hiIncl)
	})
}

// FilterALPDecimalRangeInto appends ascending physical row indices (within the
// frame selection) whose StructuralALP exact JSON decimal column col lies in [lo, hi].
func (d *PassthroughDecoder) FilterALPDecimalRangeInto(col int, dst []uint32, lo, hi storeio.ALPDecimal, loIncl, hiIncl bool) ([]uint32, error) {
	return d.filterColInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
		return v.FilterALPDecimalRangeInto(out, lo, hi, loIncl, hiIncl)
	})
}

func (d *PassthroughDecoder) filterMultiShapeInto(
	col int,
	dst []uint32,
	fn func(v *storeio.RawStreamView, out []uint32) ([]uint32, error),
) ([]uint32, error) {
	dst = dst[:0]
	shapesMatched := 0
	for s := range d.shapeCount {
		idx := s*d.numCols + col
		mode := d.colMaskModes[idx]
		if mode == storeio.RawColAbsent {
			continue
		}
		var err error
		d.filterScratch, err = fn(&d.cols[idx], d.filterScratch[:0])
		if err != nil {
			return dst[:0], ErrCorrupt
		}
		if len(d.filterScratch) == 0 {
			continue
		}
		if mode == storeio.RawColMasked {
			mapDenseOrdinalsInPlace(d.filterScratch, d.colMasks[idx])
		}
		dst = mapShapeOrdinalsToRowsInto(dst, d.filterScratch, d.shapeCodes, int(d.shapeWidth), d.physRows, s)
		shapesMatched++
	}
	if shapesMatched > 1 {
		slices.Sort(dst)
	}
	if d.hasFrameSelection() {
		dst = d.applyFrameSelection(dst)
	}
	return dst, nil
}
