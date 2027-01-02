package clusterdriver

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb-cluster/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb-cluster/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

var (
	columnarVCSDSchemaDomain = []byte("vibedb/clusterdriver/columnar-vcsd-schema/1\x00")

	// ErrColumnarVCSDSchemaMismatch is returned fail-closed when a replicated
	// VCSD command's schema digest, column count, names, types, or scales do
	// not exactly match the target table schema.
	ErrColumnarVCSDSchemaMismatch = errors.New("clusterdriver: columnar VCSD schema mismatch")
	// ErrColumnarVCSDRelationMismatch is returned when the command targets a
	// different relation ordinal than expected.
	ErrColumnarVCSDRelationMismatch = errors.New("clusterdriver: columnar VCSD relation mismatch")
	// ErrColumnarVCSDNotColumnar is returned when the target table does not use
	// columnar storage.
	ErrColumnarVCSDNotColumnar = errors.New("clusterdriver: target table is not columnar")
	// ErrColumnarVCSDOwnership is returned when any key in a replicated VCSD
	// batch falls outside the shard's owned key range.
	ErrColumnarVCSDOwnership = errors.New("clusterdriver: columnar VCSD key outside owned range")
	// ErrColumnarVCSDKeyTooLarge is returned when any key exceeds the table limit.
	ErrColumnarVCSDKeyTooLarge = errors.New("clusterdriver: columnar VCSD key exceeds table limit")
	// ErrColumnarVCSDConflict is returned in strict-insert mode when at least
	// one key in the replicated VCSD batch already exists.
	ErrColumnarVCSDConflict = errors.New("clusterdriver: columnar VCSD key conflict")
)

// ColumnarVCSDConflictMode controls duplicate-key handling against existing
// rows when applying a replicated VCSD stripe.
type ColumnarVCSDConflictMode uint8

const (
	// ColumnarVCSDUpsert applies rows deterministically last-write-wins so
	// replaying the same command is strictly idempotent.
	ColumnarVCSDUpsert ColumnarVCSDConflictMode = iota
	// ColumnarVCSDFailOnExisting rejects the entire batch fail-closed if any
	// key already exists in the target table.
	ColumnarVCSDFailOnExisting
)

// ColumnarVCSDApplyOptions configures fail-closed follower validation before
// applying a replicated VCSD stripe directly to durable columnar storage.
type ColumnarVCSDApplyOptions struct {
	// ExpectedRelation, when non-zero, requires the command's relation ID to
	// match exactly.
	ExpectedRelation replication.RelationID
	// ExpectedSchema is the exact target table columnar schema. Required.
	ExpectedSchema []columnbatch.ColSpec
	// PKArity > 0 enables exact per-key ownership checks against OwnedRange.
	PKArity    int
	OwnedRange replapply.KeyRange
	// MaxKeyBytes caps each key's encoded byte length; defaults to tbl.MaxKeyBytes().
	MaxKeyBytes  int
	ConflictMode ColumnarVCSDConflictMode
}

// ColumnarVCSDApplyResult reports metadata from one validated VCSD apply.
type ColumnarVCSDApplyResult struct {
	Relation      replication.RelationID
	RowCount      uint32
	ColCount      uint16
	Wide          bool
	PayloadBytes  int
	KeyBlockBytes int
	StripeBytes   int
}

// ColumnarVCSDSchemaDigest returns the canonical domain-separated SHA-256
// digest binding every column's name, physical type, and decimal scale.
func ColumnarVCSDSchemaDigest(cols []columnbatch.ColSpec) replication.Digest {
	h := sha256.New()
	_, _ = h.Write(columnarVCSDSchemaDomain)
	var u32 [4]byte
	binary.LittleEndian.PutUint32(u32[:], uint32(len(cols)))
	_, _ = h.Write(u32[:])
	var meta [2]byte
	for i := range cols {
		binary.LittleEndian.PutUint32(u32[:], uint32(len(cols[i].Name)))
		_, _ = h.Write(u32[:])
		_, _ = h.Write([]byte(cols[i].Name))
		meta[0] = byte(cols[i].Type)
		meta[1] = byte(cols[i].Scale)
		_, _ = h.Write(meta[:])
	}
	var digest replication.Digest
	_ = h.Sum(digest[:0])
	return digest
}

// ColumnarVCSDEncoder holds reusable leader-side scratch buffers so encoding a
// columnar bulk batch into a replicated CommandColumnarVCSD envelope happens
// exactly once with minimal warm allocations. Do not copy after first use.
type ColumnarVCSDEncoder struct {
	stripeEnc  columnbatch.StripeEncoder
	payloadBuf []byte
}

// EncodeBatchCommand encodes a standard columnbatch.Batch (1..4096 rows) once
// into a CRC32C-verified CommandColumnarVCSD envelope appended to dst.
// base provides cluster/shard/fence/client metadata; Kind, Batches, and
// ColumnarVCSD are overwritten. If base.Fingerprint is zero, the canonical
// VRCS content fingerprint is computed automatically.
func (e *ColumnarVCSDEncoder) EncodeBatchCommand(
	dst []byte,
	base replication.Command,
	relation replication.RelationID,
	cols []columnbatch.ColSpec,
	keys [][]byte,
	batch *columnbatch.Batch,
) ([]byte, error) {
	if e == nil {
		return dst, errors.New("clusterdriver: nil ColumnarVCSDEncoder")
	}
	if batch == nil || !batchMatchesColSpecs(batch, cols) {
		return dst, ErrColumnarVCSDSchemaMismatch
	}
	schemaDigest := ColumnarVCSDSchemaDigest(cols)
	var err error
	e.payloadBuf, err = replication.EncodeColumnarVCSDBatchInto(
		e.payloadBuf[:0], relation, schemaDigest, keys, batch, &e.stripeEnc,
	)
	if err != nil {
		return dst, err
	}
	return e.appendEnvelope(dst, base, relation, schemaDigest)
}

// EncodeWideCommand encodes a columnbatch.WideBatch (1..65536 rows) once into
// a CRC32C-verified CommandColumnarVCSD wide envelope appended to dst.
func (e *ColumnarVCSDEncoder) EncodeWideCommand(
	dst []byte,
	base replication.Command,
	relation replication.RelationID,
	cols []columnbatch.ColSpec,
	keys [][]byte,
	wb *columnbatch.WideBatch,
) ([]byte, error) {
	if e == nil {
		return dst, errors.New("clusterdriver: nil ColumnarVCSDEncoder")
	}
	if wb == nil || !wideBatchMatchesColSpecs(wb, cols) {
		return dst, ErrColumnarVCSDSchemaMismatch
	}
	schemaDigest := ColumnarVCSDSchemaDigest(cols)
	var err error
	e.payloadBuf, err = replication.EncodeColumnarVCSDWideInto(
		e.payloadBuf[:0], relation, schemaDigest, keys, wb, &e.stripeEnc,
	)
	if err != nil {
		return dst, err
	}
	return e.appendEnvelope(dst, base, relation, schemaDigest)
}

func (e *ColumnarVCSDEncoder) appendEnvelope(
	dst []byte,
	base replication.Command,
	relation replication.RelationID,
	schemaDigest replication.Digest,
) ([]byte, error) {
	payload := e.payloadBuf
	keyLen := int(binary.LittleEndian.Uint32(payload[48:52]))
	keyEnd := replication.ColumnarVCSDHeaderBytes + keyLen
	base.Kind = replication.CommandColumnarVCSD
	base.Batches = nil
	base.ColumnarVCSD = payload
	if base.Fingerprint == (replication.Digest{}) {
		base.Fingerprint = replication.ColumnarVCSDFingerprint(
			relation, schemaDigest,
			payload[replication.ColumnarVCSDHeaderBytes:keyEnd],
			payload[keyEnd:],
		)
	}
	return replication.AppendCommand(dst, base)
}

// ColumnarVCSDApplier holds reusable follower-side decode buffers for applying
// replicated CommandColumnarVCSD envelopes directly to durable columnar tables
// with zero JSON round-trip and no raw sync.Pool. Do not copy after first use.
type ColumnarVCSDApplier struct {
	keys          [][]byte
	keyArena      []byte
	singleBatch   columnbatch.Batch
	chunkBatches  []columnbatch.Batch
	chunkPtrs     []*columnbatch.Batch
	decodeScratch []byte
	mapper        *replapply.NativeMapper
	mapperArity   int
}

// Apply validates the outer command envelope, VRCS header CRC32C, relation ID,
// schema digest, strictly-sorted key block, optional shard key-range ownership,
// optional conflict check, VCSD column CRC32C checksums, and column metadata
// fail-closed, then writes directly via PutColumnarBatch / PutColumnarBatches.
func (a *ColumnarVCSDApplier) Apply(
	tbl *durable.Table,
	cmdBytes []byte,
	opts ColumnarVCSDApplyOptions,
) (ColumnarVCSDApplyResult, error) {
	if a == nil || tbl == nil {
		return ColumnarVCSDApplyResult{}, errors.New("clusterdriver: nil applier or table")
	}
	if !tbl.IsColumnar() {
		return ColumnarVCSDApplyResult{}, ErrColumnarVCSDNotColumnar
	}
	if len(opts.ExpectedSchema) == 0 {
		return ColumnarVCSDApplyResult{}, ErrColumnarVCSDSchemaMismatch
	}
	cmdView, err := replication.OpenCommand(cmdBytes)
	if err != nil {
		return ColumnarVCSDApplyResult{}, err
	}
	if cmdView.Kind() != replication.CommandColumnarVCSD {
		return ColumnarVCSDApplyResult{}, fmt.Errorf("%w: unexpected command kind %d", replication.ErrEnvelopeSemantic, cmdView.Kind())
	}
	vcsd, err := cmdView.OpenColumnarVCSD()
	if err != nil {
		return ColumnarVCSDApplyResult{}, err
	}
	if opts.ExpectedRelation != 0 && vcsd.Relation != opts.ExpectedRelation {
		return ColumnarVCSDApplyResult{}, ErrColumnarVCSDRelationMismatch
	}
	wantDigest := ColumnarVCSDSchemaDigest(opts.ExpectedSchema)
	if vcsd.SchemaDigest != wantDigest || int(vcsd.ColCount) != len(opts.ExpectedSchema) {
		return ColumnarVCSDApplyResult{}, ErrColumnarVCSDSchemaMismatch
	}

	var ok bool
	a.keys, a.keyArena, ok = columnbatch.DecodeKeyBlockInto(vcsd.KeyBlock, int(vcsd.RowCount), a.keys, a.keyArena)
	if !ok || len(a.keys) != int(vcsd.RowCount) {
		return ColumnarVCSDApplyResult{}, replication.ErrColumnarVCSDCorrupt
	}
	maxKeyBytes := opts.MaxKeyBytes
	if maxKeyBytes <= 0 {
		maxKeyBytes = tbl.MaxKeyBytes()
	}
	for i := range a.keys {
		if len(a.keys[i]) == 0 || (maxKeyBytes > 0 && len(a.keys[i]) > maxKeyBytes) {
			return ColumnarVCSDApplyResult{}, ErrColumnarVCSDKeyTooLarge
		}
	}
	if opts.PKArity > 0 {
		if a.mapper == nil || a.mapperArity != opts.PKArity {
			a.mapper = replapply.NewNativeMapper(opts.PKArity)
			a.mapperArity = opts.PKArity
		}
		for i := range a.keys {
			var v replapply.MutationValidation
			v, a.decodeScratch = replapply.ValidateOwnedKey(a.mapper, opts.PKArity, a.keys[i], opts.OwnedRange, a.decodeScratch)
			if v != replapply.MutationValidationAccept {
				return ColumnarVCSDApplyResult{}, ErrColumnarVCSDOwnership
			}
		}
	}

	// Decode the CRC32C-verified VCSD stripe BEFORE mutating storage so any
	// schema or payload mismatch fails closed with zero partial writes.
	var putBatches []*columnbatch.Batch
	if !vcsd.Wide {
		if err := columnbatch.DecodeBatchInto(&a.singleBatch, vcsd.Stripe); err != nil {
			return ColumnarVCSDApplyResult{}, err
		}
		if a.singleBatch.Rows != int(vcsd.RowCount) || !batchMatchesColSpecs(&a.singleBatch, opts.ExpectedSchema) {
			return ColumnarVCSDApplyResult{}, ErrColumnarVCSDSchemaMismatch
		}
		a.chunkPtrs = append(a.chunkPtrs[:0], &a.singleBatch)
		putBatches = a.chunkPtrs
	} else {
		totalRows := int(vcsd.RowCount)
		numChunks := (totalRows + columnbatch.MaxBatchRows - 1) / columnbatch.MaxBatchRows
		a.chunkBatches = slices.Grow(a.chunkBatches[:0], numChunks)[:numChunks]
		a.chunkPtrs = slices.Grow(a.chunkPtrs[:0], numChunks)[:numChunks]
		rowStart := 0
		for ci := range numChunks {
			chunkRows := min(columnbatch.MaxBatchRows, totalRows-rowStart)
			dst := &a.chunkBatches[ci]
			if err := columnbatch.DecodeWideStripeChunkInto(dst, vcsd.Stripe, rowStart, chunkRows, nil); err != nil {
				return ColumnarVCSDApplyResult{}, err
			}
			if dst.Rows != chunkRows || !batchMatchesColSpecs(dst, opts.ExpectedSchema) {
				return ColumnarVCSDApplyResult{}, ErrColumnarVCSDSchemaMismatch
			}
			a.chunkPtrs[ci] = dst
			rowStart += chunkRows
		}
		putBatches = a.chunkPtrs
	}

	if opts.ConflictMode == ColumnarVCSDFailOnExisting {
		if _, found, err := tbl.ContainsAnyColumnarKey(a.keys); err != nil {
			return ColumnarVCSDApplyResult{}, err
		} else if found {
			return ColumnarVCSDApplyResult{}, ErrColumnarVCSDConflict
		}
	}

	if len(putBatches) == 1 {
		if err := tbl.PutColumnarBatch(a.keys, putBatches[0]); err != nil {
			return ColumnarVCSDApplyResult{}, err
		}
	} else if err := tbl.PutColumnarBatches(a.keys, putBatches); err != nil {
		return ColumnarVCSDApplyResult{}, err
	}

	return ColumnarVCSDApplyResult{
		Relation:      vcsd.Relation,
		RowCount:      vcsd.RowCount,
		ColCount:      vcsd.ColCount,
		Wide:          vcsd.Wide,
		PayloadBytes:  len(cmdView.ColumnarVCSDBytes()),
		KeyBlockBytes: len(vcsd.KeyBlock),
		StripeBytes:   len(vcsd.Stripe),
	}, nil
}

// ApplyColumnarVCSD validates and applies a replicated CommandColumnarVCSD
// envelope to the bound root columnar table under the SQL publication lock.
func (a *ReplicatedApply) ApplyColumnarVCSD(
	applier *ColumnarVCSDApplier,
	cmdBytes []byte,
	opts ColumnarVCSDApplyOptions,
) (ColumnarVCSDApplyResult, error) {
	if a == nil || a.database == nil || applier == nil {
		return ColumnarVCSDApplyResult{}, ErrReplicatedApplyClosed
	}
	a.database.Lock()
	defer a.database.Unlock()
	if err := a.checkActiveLocked(); err != nil {
		return ColumnarVCSDApplyResult{}, err
	}
	if a.table == nil || a.table.Durable() == nil {
		return ColumnarVCSDApplyResult{}, ErrReplicatedApplyMismatch
	}
	return applier.Apply(a.table.Durable(), cmdBytes, opts)
}

func batchMatchesColSpecs(b *columnbatch.Batch, cols []columnbatch.ColSpec) bool {
	if b == nil || len(b.Cols) != len(cols) {
		return false
	}
	for i := range cols {
		if b.Cols[i].Name != cols[i].Name ||
			b.Cols[i].Type != cols[i].Type ||
			(cols[i].Type == columnbatch.TypeDecimal && b.Cols[i].Scale != cols[i].Scale) {
			return false
		}
	}
	return true
}

func wideBatchMatchesColSpecs(wb *columnbatch.WideBatch, cols []columnbatch.ColSpec) bool {
	if wb == nil || len(wb.Cols) != len(cols) {
		return false
	}
	for i := range cols {
		if wb.Cols[i].Name != cols[i].Name ||
			wb.Cols[i].Type != cols[i].Type ||
			(cols[i].Type == columnbatch.TypeDecimal && wb.Cols[i].Scale != cols[i].Scale) {
			return false
		}
	}
	return true
}
