package colwire

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibekit/crc32c"
)

// CWVC frames carry projected, compressed VCSD columnar stripes directly from
// shard storage to the receiver without shard-side decompression or re-encoding
// into CSB2/XCB2. Unprojected column payloads are omitted on the wire; selected
// column spans and their per-column CRC32Cs are copied verbatim inside a valid
// compact VCSD stripe protected by an outer Castagnoli CRC32C trailer.
//
// Layout (little-endian):
//
//	header  = magic("CWVC", 4B) | version(u8=1) | flags(u8=0) |
//	          colCount(u16) | rowCount(u32) | colMask(u64) |
//	          srcColCount(u16) | reserved(u16=0) | payloadLen(u32)
//	payload = compact projected VCSD stripe (payloadLen bytes)
//	trailer = crc32c(header || payload) (u32)
const (
	vcsdMagic0     = 'C'
	vcsdMagic1     = 'W'
	vcsdMagic2     = 'V'
	vcsdMagic3     = 'C'
	vcsdVersion    = 1
	vcsdHdrLen     = 28
	vcsdTrailerLen = 4
	vcsdMaxCols    = 64
)

// IsVCSDPassthrough reports whether src starts with a CWVC frame magic.
func IsVCSDPassthrough(src []byte) bool {
	return len(src) >= 4 &&
		src[0] == vcsdMagic0 && src[1] == vcsdMagic1 &&
		src[2] == vcsdMagic2 && src[3] == vcsdMagic3
}

func validVCSDColMask(srcCols uint16, colMask uint64) bool {
	if srcCols > vcsdMaxCols {
		return false
	}
	if srcCols == vcsdMaxCols {
		return true
	}
	valid := (uint64(1) << srcCols) - 1
	return colMask&^valid == 0
}

// AppendVCSDPassthrough validates the header, directory CRC32C, bounds, and
// ONLY the projected columns selected by colMask in vcsdRaw (via
// columnbatch.OpenProjectedStripeMask), then appends a CRC32C-protected CWVC
// frame containing a compact projected VCSD stripe directly to dst.
//
// Unprojected column payloads are neither hashed, decompressed, nor copied.
// When vs is non-nil it is reused as scratch to achieve 0 allocs/op warm with
// sufficient dst capacity. dst must not alias vcsdRaw.
func AppendVCSDPassthrough(dst, vcsdRaw []byte, colMask uint64, vs *columnbatch.VerifiedStripe) ([]byte, error) {
	var local columnbatch.VerifiedStripe
	if vs == nil {
		vs = &local
	}
	if err := columnbatch.OpenProjectedStripeMask(vcsdRaw, colMask, vs); err != nil {
		return dst, ErrCorrupt
	}
	srcCols := vs.NumCols()
	rows := vs.Rows()
	if srcCols > vcsdMaxCols || rows < 0 || uint64(rows) > math.MaxUint32 {
		vs.Clear()
		return dst, ErrCorrupt
	}
	projCols := bits.OnesCount64(colMask)
	full := projCols == srcCols

	var payloadLen uint64
	compactDirLen := columnbatch.StripeHeaderSize + projCols*columnbatch.StripeEntrySize
	if full {
		payloadLen = uint64(len(vcsdRaw))
	} else {
		payloadLen = uint64(compactDirLen)
		srcDirEnd := columnbatch.StripeHeaderSize + srcCols*columnbatch.StripeEntrySize
		for m := colMask; m != 0; m &= m - 1 {
			c := bits.TrailingZeros64(m)
			entryOff := columnbatch.StripeHeaderSize + c*columnbatch.StripeEntrySize
			srcStart := srcDirEnd
			if c > 0 {
				srcStart = int(binary.LittleEndian.Uint32(vcsdRaw[entryOff-columnbatch.StripeEntrySize:]))
			}
			srcEnd := int(binary.LittleEndian.Uint32(vcsdRaw[entryOff:]))
			payloadLen += uint64(srcEnd - srcStart)
		}
	}
	if payloadLen > math.MaxUint32 {
		vs.Clear()
		return dst, ErrCorrupt
	}
	totalU64 := uint64(vcsdHdrLen) + payloadLen + uint64(vcsdTrailerLen)
	if totalU64 > math.MaxInt {
		vs.Clear()
		return dst, ErrCorrupt
	}
	total := int(totalU64)
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]

	hdr := dst[start : start+vcsdHdrLen]
	hdr[0] = vcsdMagic0
	hdr[1] = vcsdMagic1
	hdr[2] = vcsdMagic2
	hdr[3] = vcsdMagic3
	hdr[4] = vcsdVersion
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(projCols))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(rows))
	binary.LittleEndian.PutUint64(hdr[12:20], colMask)
	binary.LittleEndian.PutUint16(hdr[20:22], uint16(srcCols))
	binary.LittleEndian.PutUint16(hdr[22:24], 0)
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(payloadLen))

	payloadStart := start + vcsdHdrLen
	payloadEnd := payloadStart + int(payloadLen)
	payload := dst[payloadStart:payloadEnd]

	if full {
		copy(payload, vcsdRaw)
	} else {
		copy(payload[0:4], columnbatch.StripeMagic)
		binary.LittleEndian.PutUint32(payload[4:8], uint32(projCols))
		binary.LittleEndian.PutUint32(payload[8:12], uint32(rows))
		dirPos := columnbatch.StripeHeaderSize
		dataPos := compactDirLen
		srcDirEnd := columnbatch.StripeHeaderSize + srcCols*columnbatch.StripeEntrySize
		for m := colMask; m != 0; m &= m - 1 {
			c := bits.TrailingZeros64(m)
			entryOff := columnbatch.StripeHeaderSize + c*columnbatch.StripeEntrySize
			srcStart := srcDirEnd
			if c > 0 {
				srcStart = int(binary.LittleEndian.Uint32(vcsdRaw[entryOff-columnbatch.StripeEntrySize:]))
			}
			srcEnd := int(binary.LittleEndian.Uint32(vcsdRaw[entryOff:]))
			// Preserve spanCRC, meta (nameLen/flags/colType), enc, and scale verbatim.
			copy(payload[dirPos:dirPos+columnbatch.StripeEntrySize], vcsdRaw[entryOff:entryOff+columnbatch.StripeEntrySize])
			dataPos += copy(payload[dataPos:], vcsdRaw[srcStart:srcEnd])
			binary.LittleEndian.PutUint32(payload[dirPos:dirPos+4], uint32(dataPos))
			dirPos += columnbatch.StripeEntrySize
		}
		dirCRC := crc32c.Update(crc32c.Checksum(payload[:12]), payload[columnbatch.StripeHeaderSize:compactDirLen])
		binary.LittleEndian.PutUint32(payload[12:16], dirCRC)
	}

	trailer := crc32c.Checksum(dst[start:payloadEnd])
	binary.LittleEndian.PutUint32(dst[payloadEnd:payloadEnd+vcsdTrailerLen], trailer)
	return dst, nil
}

func decodeVCSDHeader(src []byte, maxRows, maxBytes int) (
	colCount uint16,
	srcColCount uint16,
	rowCount uint32,
	colMask uint64,
	payload []byte,
	rest []byte,
	ok bool,
) {
	if len(src) < vcsdHdrLen+vcsdTrailerLen || !IsVCSDPassthrough(src) ||
		src[4] != vcsdVersion || src[5] != 0 {
		return 0, 0, 0, 0, nil, nil, false
	}
	colCount = binary.LittleEndian.Uint16(src[6:8])
	rowCount = binary.LittleEndian.Uint32(src[8:12])
	colMask = binary.LittleEndian.Uint64(src[12:20])
	srcColCount = binary.LittleEndian.Uint16(src[20:22])
	reserved := binary.LittleEndian.Uint16(src[22:24])
	payloadLen := binary.LittleEndian.Uint32(src[24:28])
	if reserved != 0 ||
		!validVCSDColMask(srcColCount, colMask) ||
		int(colCount) != bits.OnesCount64(colMask) ||
		(maxRows > 0 && uint64(rowCount) > uint64(maxRows)) ||
		(maxBytes > 0 && uint64(payloadLen) > uint64(maxBytes)) ||
		uint64(payloadLen) > uint64(len(src)-vcsdHdrLen-vcsdTrailerLen) {
		return 0, 0, 0, 0, nil, nil, false
	}
	frameEnd := vcsdHdrLen + int(payloadLen)
	wantCRC := binary.LittleEndian.Uint32(src[frameEnd : frameEnd+vcsdTrailerLen])
	if crc32c.Checksum(src[:frameEnd]) != wantCRC {
		return 0, 0, 0, 0, nil, nil, false
	}
	payload = src[vcsdHdrLen:frameEnd:frameEnd]
	minPayload := uint64(columnbatch.StripeHeaderSize) + uint64(colCount)*uint64(columnbatch.StripeEntrySize)
	if uint64(len(payload)) < minPayload ||
		string(payload[:4]) != columnbatch.StripeMagic ||
		binary.LittleEndian.Uint32(payload[4:8]) != uint32(colCount) ||
		binary.LittleEndian.Uint32(payload[8:12]) != rowCount {
		return 0, 0, 0, 0, nil, nil, false
	}
	return colCount, srcColCount, rowCount, colMask, payload, src[frameEnd+vcsdTrailerLen:], true
}

// ScanVCSDPassthroughStream validates every consecutive CWVC frame header,
// bounds, column count, colMask, VCSD header dimensions, and outer CRC32C
// trailer in src under limits without unpacking rows or allocating heap memory.
// Returns total rows and the trailing bytes after the final CWVC frame.
func ScanVCSDPassthroughStream(src []byte, limits DecodeLimits) (rows int, rest []byte, err error) {
	if !IsVCSDPassthrough(src) {
		return 0, nil, ErrCorrupt
	}
	total := 0
	totalBytes := 0
	for IsVCSDPassthrough(src) {
		remBytes := 0
		if limits.Bytes > 0 {
			remBytes = limits.Bytes - totalBytes
			if remBytes <= 0 {
				return 0, nil, ErrCorrupt
			}
		}
		colCount, _, rowCount, _, payload, next, ok := decodeVCSDHeader(src, 0, remBytes)
		if !ok || int(colCount) != limits.Columns {
			return 0, nil, ErrCorrupt
		}
		if limits.Rows > 0 && uint64(rowCount) > uint64(limits.Rows-total) {
			return 0, nil, ErrCorrupt
		}
		if limits.Cells > 0 && rowCount != 0 && colCount != 0 &&
			uint64(rowCount) > uint64(limits.Cells)/uint64(colCount)-uint64(total) {
			return 0, nil, ErrCorrupt
		}
		total += int(rowCount)
		totalBytes += len(payload)
		src = next
	}
	return total, src, nil
}

// VCSDDecoder validates and exposes projected compact VCSD stripes directly
// from received CWVC wire buffers with zero allocations warm.
// Not safe for concurrent use by multiple goroutines.
type VCSDDecoder struct {
	// MaxRows, when positive, refuses frames claiming more rows.
	MaxRows int
	// MaxBytes, when positive, refuses frames whose VCSD payload exceeds MaxBytes.
	MaxBytes int

	colCount    int
	srcColCount int
	rowCount    int
	colMask     uint64
	payload     []byte
	stripe      columnbatch.VerifiedStripe
}

// Columns returns the projected column count of the last decoded frame.
func (d *VCSDDecoder) Columns() int { return d.colCount }

// SourceColumns returns the column count of the source stripe before projection.
func (d *VCSDDecoder) SourceColumns() int { return d.srcColCount }

// Rows returns the row count of the last decoded frame.
func (d *VCSDDecoder) Rows() int { return d.rowCount }

// ColMask returns the projected source-column bitmask of the last decoded frame.
func (d *VCSDDecoder) ColMask() uint64 { return d.colMask }

// Payload returns the borrowed compact projected VCSD stripe bytes from the last
// decoded frame. Valid until Release or the next Decode call.
func (d *VCSDDecoder) Payload() []byte { return d.payload }

// Stripe returns the validated columnbatch.VerifiedStripe handle for executing
// zero-decompress filters, aggregates, joins, or chunked decodes directly over
// the borrowed wire buffer. Valid until Release or the next Decode call.
func (d *VCSDDecoder) Stripe() *columnbatch.VerifiedStripe { return &d.stripe }

// Release drops borrowed references into the last wire buffer.
func (d *VCSDDecoder) Release() {
	d.stripe.Clear()
	d.payload = nil
	d.colCount = 0
	d.srcColCount = 0
	d.rowCount = 0
	d.colMask = 0
}

// Decode validates the CWVC frame at the front of src (magic, version, flags,
// reserved, colMask, bounds, outer CRC32C trailer, compact VCSD directory and
// per-column CRC32Cs, and exact colCount/rowCount agreement) and returns the
// trailing bytes after the frame. Fails closed and clears d on any error.
func (d *VCSDDecoder) Decode(src []byte) ([]byte, error) {
	colCount, srcColCount, rowCount, colMask, payload, rest, ok := decodeVCSDHeader(src, d.MaxRows, d.MaxBytes)
	if !ok {
		d.Release()
		return nil, ErrCorrupt
	}
	if err := columnbatch.OpenVerifiedStripe(payload, &d.stripe); err != nil {
		d.Release()
		return nil, ErrCorrupt
	}
	if d.stripe.NumCols() != int(colCount) || d.stripe.Rows() != int(rowCount) {
		d.Release()
		return nil, ErrCorrupt
	}
	d.colCount = int(colCount)
	d.srcColCount = int(srcColCount)
	d.rowCount = int(rowCount)
	d.colMask = colMask
	d.payload = payload
	return rest, nil
}

// DecodeBatchInto decodes the last validated standard CWVC stripe
// (Rows <= columnbatch.MaxBatchRows) into dst, skipping redundant CRC32C
// re-checks already completed by Decode. Reusing dst achieves 0 allocs/op warm
// once column names are populated. For wide stripes (Rows > MaxBatchRows), use
// d.Stripe().DecodeWideChunkWithScratchInto instead.
func (d *VCSDDecoder) DecodeBatchInto(dst *columnbatch.Batch) error {
	if dst == nil || len(d.payload) == 0 || d.rowCount > columnbatch.MaxBatchRows {
		return ErrCorrupt
	}
	if err := columnbatch.DecodeBatchProjectedTrustedCRCInto(dst, d.payload, nil); err != nil {
		return ErrCorrupt
	}
	return nil
}
