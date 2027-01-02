package replication

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	// ColumnarVCSDHeaderBytes is the fixed VRCS payload header length.
	ColumnarVCSDHeaderBytes = 64
	// ColumnarVCSDFlagWide permits up to columnbatch.MaxWideStripeRows (65536) rows.
	// When clear, the payload is capped at columnbatch.MaxBatchRows (4096).
	ColumnarVCSDFlagWide = uint8(1 << 0)

	columnarVCSDVersion    = uint8(1)
	columnarVCSDMagic0     = 'V'
	columnarVCSDMagic1     = 'R'
	columnarVCSDMagic2     = 'C'
	columnarVCSDMagic3     = 'S'
	columnarVCSDFlagMask   = ColumnarVCSDFlagWide
	columnarVCSDCacheMax   = columnbatch.MaxWideStripeBytes
	columnarVCSDPayloadMax = MaxCommandBytes - commandHeaderBytes - envelopeChecksumBytes - 3
	maxPooledVCSDKeyBytes  = 1 << 20
)

var columnarVCSDKeyBufPool = memlife.NewPool(
	func() *[]byte { return new([]byte) },
	func(b *[]byte) bool {
		*b = memlife.ReuseBytes(*b, maxPooledVCSDKeyBytes)
		return true
	},
)

var (
	columnarVCSDFingerprintDomain = []byte("vibedb/replication/columnar-vcsd/1\x00")

	// ErrColumnarVCSDCorrupt reports a malformed, truncated, CRC-mismatched, or
	// unsorted-key VRCS payload.
	ErrColumnarVCSDCorrupt = errors.New("replication: corrupt columnar VCSD payload")
)

// ColumnarVCSDView is a validated, zero-copy borrowed view of one VRCS payload.
// KeyBlock and Stripe alias the validated input slice and remain read-only.
type ColumnarVCSDView struct {
	Relation     RelationID
	SchemaDigest Digest
	ColCount     uint16
	RowCount     uint32
	Wide         bool
	KeyBlock     []byte
	Stripe       []byte
}

// FirstKey returns a zero-copy view of row 0's encoded primary key.
func (v ColumnarVCSDView) FirstKey() ([]byte, bool) {
	if v.RowCount == 0 || len(v.KeyBlock) == 0 {
		return nil, false
	}
	return columnbatch.FirstKeyInBlock(v.KeyBlock, int(v.RowCount))
}

// AppendLastKey appends the encoded primary key of the final row to dst.
func (v ColumnarVCSDView) AppendLastKey(dst []byte) ([]byte, bool) {
	if v.RowCount == 0 || len(v.KeyBlock) == 0 {
		return dst, false
	}
	return columnbatch.AppendKeyFromBlock(dst, v.KeyBlock, int(v.RowCount), int(v.RowCount)-1)
}

// ColumnarVCSDFingerprint returns the canonical domain-separated SHA-256
// request fingerprint binding relation, schema digest, key block, and stripe.
func ColumnarVCSDFingerprint(relation RelationID, schemaDigest Digest, keyBlock, stripe []byte) Digest {
	h := sha256.New()
	_, _ = h.Write(columnarVCSDFingerprintDomain)
	var meta [18]byte
	binary.LittleEndian.PutUint16(meta[0:2], uint16(relation))
	binary.LittleEndian.PutUint64(meta[2:10], uint64(len(keyBlock)))
	binary.LittleEndian.PutUint64(meta[10:18], uint64(len(stripe)))
	_, _ = h.Write(meta[:])
	_, _ = h.Write(schemaDigest[:])
	_, _ = h.Write(keyBlock)
	_, _ = h.Write(stripe)
	var digest Digest
	_ = h.Sum(digest[:0])
	return digest
}

// EncodeColumnarVCSDBatchInto encodes keys and a standard columnbatch.Batch
// (1..4096 rows) once into a CRC32C-verified VRCS payload appended to dst.
// Caller reuses dst and enc for low-alloc warm encoding.
func EncodeColumnarVCSDBatchInto(
	dst []byte,
	relation RelationID,
	schemaDigest Digest,
	keys [][]byte,
	batch *columnbatch.Batch,
	enc *columnbatch.StripeEncoder,
) ([]byte, error) {
	if batch == nil || batch.Rows <= 0 || batch.Rows > columnbatch.MaxBatchRows ||
		len(keys) != batch.Rows || len(batch.Cols) == 0 || len(batch.Cols) > columnbatch.MaxBatchCols {
		return dst, semantic("columnar VCSD batch dimensions")
	}
	if err := validateColumnarVCSDHeaderArgs(relation, schemaDigest, len(batch.Cols), batch.Rows, false); err != nil {
		return dst, err
	}
	if enc == nil {
		var local columnbatch.StripeEncoder
		enc = &local
	}
	start := len(dst)
	dst = extendZeroed(dst, ColumnarVCSDHeaderBytes)
	kb := columnarVCSDKeyBufPool.Get()
	defer columnarVCSDKeyBufPool.Put(kb)
	var err error
	*kb, err = columnbatch.EncodeKeyBlockInto((*kb)[:0], keys)
	if err != nil {
		return dst[:start], errors.Join(ErrEnvelopeSemantic, err)
	}
	keyLen := len(*kb)
	dst = append(dst, (*kb)...)
	stripeStart := len(dst)
	dst, err = enc.EncodeBatch(dst, batch)
	if err != nil {
		return dst[:start], errors.Join(ErrEnvelopeSemantic, err)
	}
	stripeLen := len(dst) - stripeStart
	if err := sealColumnarVCSDHeader(dst[start:], relation, schemaDigest, uint16(len(batch.Cols)), uint32(batch.Rows), 0, keyLen, stripeLen); err != nil {
		return dst[:start], err
	}
	return dst, nil
}

// EncodeColumnarVCSDWideInto encodes keys and a columnbatch.WideBatch
// (1..65536 rows) once into a CRC32C-verified VRCS wide payload appended to dst.
func EncodeColumnarVCSDWideInto(
	dst []byte,
	relation RelationID,
	schemaDigest Digest,
	keys [][]byte,
	wb *columnbatch.WideBatch,
	enc *columnbatch.StripeEncoder,
) ([]byte, error) {
	if wb == nil || wb.Rows <= 0 || wb.Rows > columnbatch.MaxWideStripeRows ||
		len(keys) != wb.Rows || len(wb.Cols) == 0 || len(wb.Cols) > columnbatch.MaxBatchCols {
		return dst, semantic("columnar VCSD wide batch dimensions")
	}
	if err := validateColumnarVCSDHeaderArgs(relation, schemaDigest, len(wb.Cols), wb.Rows, true); err != nil {
		return dst, err
	}
	if enc == nil {
		var local columnbatch.StripeEncoder
		enc = &local
	}
	start := len(dst)
	dst = extendZeroed(dst, ColumnarVCSDHeaderBytes)
	kb := columnarVCSDKeyBufPool.Get()
	defer columnarVCSDKeyBufPool.Put(kb)
	var err error
	*kb, err = columnbatch.EncodeKeyBlockInto((*kb)[:0], keys)
	if err != nil {
		return dst[:start], errors.Join(ErrEnvelopeSemantic, err)
	}
	keyLen := len(*kb)
	dst = append(dst, (*kb)...)
	stripeStart := len(dst)
	dst, err = enc.EncodeWideStripe(dst, wb)
	if err != nil {
		return dst[:start], errors.Join(ErrEnvelopeSemantic, err)
	}
	stripeLen := len(dst) - stripeStart
	if err := sealColumnarVCSDHeader(dst[start:], relation, schemaDigest, uint16(len(wb.Cols)), uint32(wb.Rows), ColumnarVCSDFlagWide, keyLen, stripeLen); err != nil {
		return dst[:start], err
	}
	return dst, nil
}

// EncodeColumnarVCSDRawInto wraps an already-encoded front-coded keyBlock and
// CRC32C-verified VCSD stripe into a VRCS payload without re-encoding either.
// Inputs are strictly validated fail-closed before returning.
func EncodeColumnarVCSDRawInto(
	dst []byte,
	relation RelationID,
	schemaDigest Digest,
	colCount uint16,
	rowCount uint32,
	wide bool,
	keyBlock, stripe []byte,
) ([]byte, error) {
	var flags uint8
	if wide {
		flags = ColumnarVCSDFlagWide
	}
	total := uint64(ColumnarVCSDHeaderBytes) + uint64(len(keyBlock)) + uint64(len(stripe))
	if total > uint64(columnarVCSDPayloadMax) || uint64(len(stripe)) > uint64(columnarVCSDCacheMax) {
		return dst, ErrEnvelopeTooLarge
	}
	if err := validateColumnarVCSDHeaderArgs(relation, schemaDigest, int(colCount), int(rowCount), wide); err != nil {
		return dst, err
	}
	if err := validateColumnarVCSDBody(colCount, rowCount, wide, keyBlock, stripe); err != nil {
		return dst, err
	}
	start := len(dst)
	dst = extendZeroed(dst, int(total))
	frame := dst[start:]
	copy(frame[ColumnarVCSDHeaderBytes:], keyBlock)
	copy(frame[ColumnarVCSDHeaderBytes+len(keyBlock):], stripe)
	if err := sealColumnarVCSDHeader(frame, relation, schemaDigest, colCount, rowCount, flags, len(keyBlock), len(stripe)); err != nil {
		return dst[:start], err
	}
	return dst, nil
}

// OpenColumnarVCSDPayload strictly validates the VRCS header, CRC32C, bounds,
// front-coded strictly-sorted key block, and VCSD stripe CRCs, returning a
// zero-copy borrowed view. Fails closed with zero allocation on valid input.
func OpenColumnarVCSDPayload(payload []byte) (ColumnarVCSDView, error) {
	if len(payload) < ColumnarVCSDHeaderBytes {
		return ColumnarVCSDView{}, errors.Join(ErrEnvelopeCorrupt, ErrColumnarVCSDCorrupt)
	}
	if len(payload) > columnarVCSDPayloadMax {
		return ColumnarVCSDView{}, ErrEnvelopeTooLarge
	}
	if payload[0] != columnarVCSDMagic0 || payload[1] != columnarVCSDMagic1 ||
		payload[2] != columnarVCSDMagic2 || payload[3] != columnarVCSDMagic3 {
		return ColumnarVCSDView{}, errors.Join(ErrEnvelopeCorrupt, ErrColumnarVCSDCorrupt)
	}
	if payload[4] != columnarVCSDVersion || payload[5]&^columnarVCSDFlagMask != 0 {
		return ColumnarVCSDView{}, errors.Join(ErrEnvelopeSemantic, ErrColumnarVCSDCorrupt)
	}
	if binary.LittleEndian.Uint16(payload[14:16]) != 0 ||
		binary.LittleEndian.Uint32(payload[56:60]) != 0 {
		return ColumnarVCSDView{}, errors.Join(ErrEnvelopeSemantic, ErrColumnarVCSDCorrupt)
	}
	wantCRC := binary.LittleEndian.Uint32(payload[60:64])
	if crc32.Checksum(payload[:60], castagnoliTable) != wantCRC {
		return ColumnarVCSDView{}, errors.Join(ErrEnvelopeCorrupt, ErrColumnarVCSDCorrupt)
	}
	wide := payload[5]&ColumnarVCSDFlagWide != 0
	colCount := binary.LittleEndian.Uint16(payload[6:8])
	rowCount := binary.LittleEndian.Uint32(payload[8:12])
	relation := RelationID(binary.LittleEndian.Uint16(payload[12:14]))
	var schemaDigest Digest
	copy(schemaDigest[:], payload[16:48])
	keyLen := uint64(binary.LittleEndian.Uint32(payload[48:52]))
	stripeLen := uint64(binary.LittleEndian.Uint32(payload[52:56]))

	if err := validateColumnarVCSDHeaderArgs(relation, schemaDigest, int(colCount), int(rowCount), wide); err != nil {
		return ColumnarVCSDView{}, err
	}
	if keyLen == 0 || stripeLen < columnbatch.StripeHeaderSize || stripeLen > uint64(columnarVCSDCacheMax) {
		return ColumnarVCSDView{}, errors.Join(ErrEnvelopeCorrupt, ErrColumnarVCSDCorrupt)
	}
	if keyLen+stripeLen != uint64(len(payload)-ColumnarVCSDHeaderBytes) {
		return ColumnarVCSDView{}, errors.Join(ErrEnvelopeCorrupt, ErrColumnarVCSDCorrupt)
	}
	keyEnd := ColumnarVCSDHeaderBytes + int(keyLen)
	keyBlock := payload[ColumnarVCSDHeaderBytes:keyEnd:keyEnd]
	stripe := payload[keyEnd:len(payload):len(payload)]
	if err := validateColumnarVCSDBody(colCount, rowCount, wide, keyBlock, stripe); err != nil {
		return ColumnarVCSDView{}, err
	}
	return ColumnarVCSDView{
		Relation:     relation,
		SchemaDigest: schemaDigest,
		ColCount:     colCount,
		RowCount:     rowCount,
		Wide:         wide,
		KeyBlock:     keyBlock,
		Stripe:       stripe,
	}, nil
}

func columnarVCSDHeaderMeta(payload []byte) (RelationID, uint32) {
	return RelationID(binary.LittleEndian.Uint16(payload[12:14])),
		binary.LittleEndian.Uint32(payload[8:12])
}

func validateColumnarVCSDHeaderArgs(relation RelationID, schemaDigest Digest, colCount, rowCount int, wide bool) error {
	if relation == 0 || relation > MaxRelationID {
		return semantic("columnar VCSD relation identity")
	}
	if !nonzeroDigest(schemaDigest) {
		return semantic("columnar VCSD schema digest is zero")
	}
	if colCount <= 0 || colCount > columnbatch.MaxBatchCols {
		return semantic("columnar VCSD column count")
	}
	maxRows := columnbatch.MaxBatchRows
	if wide {
		maxRows = columnbatch.MaxWideStripeRows
	}
	if rowCount <= 0 || rowCount > maxRows || rowCount > MaxMutations {
		return semantic("columnar VCSD row count")
	}
	return nil
}

func validateColumnarVCSDBody(colCount uint16, rowCount uint32, wide bool, keyBlock, stripe []byte) error {
	if err := columnbatch.ValidateKeyBlock(keyBlock, int(rowCount)); err != nil {
		return errors.Join(ErrEnvelopeCorrupt, ErrColumnarVCSDCorrupt, err)
	}
	var (
		sCols int
		sRows int
		err   error
	)
	if wide {
		sCols, sRows, err = columnbatch.ValidateWideStripe(stripe)
	} else {
		sCols, sRows, err = columnbatch.ValidateStripe(stripe)
	}
	if err != nil {
		return errors.Join(ErrEnvelopeCorrupt, ErrColumnarVCSDCorrupt, err)
	}
	if sCols != int(colCount) || sRows != int(rowCount) {
		return errors.Join(ErrEnvelopeSemantic, ErrColumnarVCSDCorrupt)
	}
	return nil
}

func sealColumnarVCSDHeader(frame []byte, relation RelationID, schemaDigest Digest, colCount uint16, rowCount uint32, flags uint8, keyLen, stripeLen int) error {
	if stripeLen < columnbatch.StripeHeaderSize || stripeLen > columnarVCSDCacheMax {
		return ErrEnvelopeTooLarge
	}
	total := uint64(ColumnarVCSDHeaderBytes) + uint64(keyLen) + uint64(stripeLen)
	if total > uint64(columnarVCSDPayloadMax) || keyLen == 0 {
		return ErrEnvelopeTooLarge
	}
	frame[0] = columnarVCSDMagic0
	frame[1] = columnarVCSDMagic1
	frame[2] = columnarVCSDMagic2
	frame[3] = columnarVCSDMagic3
	frame[4] = columnarVCSDVersion
	frame[5] = flags
	binary.LittleEndian.PutUint16(frame[6:8], colCount)
	binary.LittleEndian.PutUint32(frame[8:12], rowCount)
	binary.LittleEndian.PutUint16(frame[12:14], uint16(relation))
	binary.LittleEndian.PutUint16(frame[14:16], 0)
	copy(frame[16:48], schemaDigest[:])
	binary.LittleEndian.PutUint32(frame[48:52], uint32(keyLen))
	binary.LittleEndian.PutUint32(frame[52:56], uint32(stripeLen))
	binary.LittleEndian.PutUint32(frame[56:60], 0)
	crc := crc32.Checksum(frame[:60], castagnoliTable)
	binary.LittleEndian.PutUint32(frame[60:64], crc)
	return nil
}
