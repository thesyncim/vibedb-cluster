package clusterdriver

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb-cluster/distribution"
	"github.com/thesyncim/vibedb-cluster/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb-cluster/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func vcsdTestSpecs() []columnbatch.ColSpec {
	return []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "price", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "latency_ms", Type: columnbatch.TypeFloat64},
		{Name: "ok", Type: columnbatch.TypeBool},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "region", Type: columnbatch.TypeBytes},
	}
}

func vcsdTestCommandBase() replication.Command {
	return replication.Command{
		ClusterID:              replication.ID128{1},
		ClusterIncarnation:     replication.ID128{2},
		TopologyRecoveryEpoch:  1,
		Distribution:           "dist-a",
		Shard:                  "shard-0",
		AllocationGeneration:   1,
		ShardIncarnation:       replication.ID128{3},
		GroupID:                replication.ID128{4},
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		OwnershipEpoch:         1,
		SchemaGeneration:       1,
		RoutingVersion:         1,
		RouteGeneration:        1,
		Tenant:                 []byte("tenant-1"),
		ClientID:               replication.ID128{5},
		ClientEpoch:            1,
		ClientSequence:         1,
	}
}

func makeDriverTestBatch(startID, rows int) ([][]byte, *columnbatch.Batch) {
	services := []string{"api-gateway", "auth-svc", "billing-core", "search-idx"}
	regions := []string{"us-east-1", "eu-west-1", "ap-south-1"}
	keys := make([][]byte, rows)
	b := &columnbatch.Batch{
		Rows: rows,
		Cols: []columnbatch.Column{
			{Name: "id", Type: columnbatch.TypeInt64, Rows: rows, I64: make([]int64, rows)},
			{Name: "ts", Type: columnbatch.TypeInt64, Rows: rows, I64: make([]int64, rows)},
			{Name: "price", Type: columnbatch.TypeDecimal, Scale: 2, Rows: rows, I64: make([]int64, rows), Nulls: make([]uint64, columnbatch.NullWords(rows))},
			{Name: "latency_ms", Type: columnbatch.TypeFloat64, Rows: rows, F64: make([]float64, rows)},
			{Name: "ok", Type: columnbatch.TypeBool, Rows: rows, Bools: make([]uint64, columnbatch.NullWords(rows))},
			{Name: "service", Type: columnbatch.TypeBytes, Rows: rows, Refs: make([]uint64, rows), Nulls: make([]uint64, columnbatch.NullWords(rows))},
			{Name: "region", Type: columnbatch.TypeBytes, Rows: rows, Refs: make([]uint64, rows)},
		},
	}
	for r := range rows {
		id := uint64(startID + r)
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], id)
		keys[r] = append([]byte(nil), k[:]...)
		b.Cols[0].I64[r] = int64(id)
		b.Cols[1].I64[r] = 1700000000000 + int64(id)*1000
		if id%17 == 0 {
			b.Cols[2].SetNull(r)
		} else {
			b.Cols[2].I64[r] = int64(1000 + (id%250)*5)
		}
		b.Cols[3].F64[r] = 1.25 + float64(id%50)*0.5
		if id%5 != 0 {
			b.Cols[4].Bools[r>>6] |= 1 << (uint(r) & 63)
		}
		if id%13 == 0 {
			b.Cols[5].SetNull(r)
		} else {
			svc := services[int(id)%len(services)]
			off := len(b.Cols[5].Arena)
			b.Cols[5].Arena = append(b.Cols[5].Arena, svc...)
			b.Cols[5].Refs[r] = columnbatch.PackRef(off, len(svc))
		}
		reg := regions[int(id)%len(regions)]
		off := len(b.Cols[6].Arena)
		b.Cols[6].Arena = append(b.Cols[6].Arena, reg...)
		b.Cols[6].Refs[r] = columnbatch.PackRef(off, len(reg))
	}
	return keys, b
}

func makeDriverTestWideBatch(startID, rows int) ([][]byte, *columnbatch.WideBatch) {
	services := []string{"api-gateway", "auth-svc", "billing-core", "search-idx"}
	regions := []string{"us-east-1", "eu-west-1", "ap-south-1"}
	nw := columnbatch.NullWords(rows)
	keys := make([][]byte, rows)
	wb := &columnbatch.WideBatch{
		Rows: rows,
		Cols: []columnbatch.Column{
			{Name: "id", Type: columnbatch.TypeInt64, Rows: rows, I64: make([]int64, rows)},
			{Name: "ts", Type: columnbatch.TypeInt64, Rows: rows, I64: make([]int64, rows)},
			{Name: "price", Type: columnbatch.TypeDecimal, Scale: 2, Rows: rows, I64: make([]int64, rows), Nulls: make([]uint64, nw)},
			{Name: "latency_ms", Type: columnbatch.TypeFloat64, Rows: rows, F64: make([]float64, rows)},
			{Name: "ok", Type: columnbatch.TypeBool, Rows: rows, Bools: make([]uint64, nw)},
			{Name: "service", Type: columnbatch.TypeBytes, Rows: rows, Refs: make([]uint64, rows), Nulls: make([]uint64, nw)},
			{Name: "region", Type: columnbatch.TypeBytes, Rows: rows, Refs: make([]uint64, rows)},
		},
	}
	for r := range rows {
		id := uint64(startID + r)
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], id)
		keys[r] = append([]byte(nil), k[:]...)
		wb.Cols[0].I64[r] = int64(id)
		wb.Cols[1].I64[r] = 1700000000000 + int64(id)*1000
		if id%17 == 0 {
			wb.Cols[2].SetNull(r)
		} else {
			wb.Cols[2].I64[r] = int64(1000 + (id%250)*5)
		}
		wb.Cols[3].F64[r] = 1.25 + float64(id%50)*0.5
		if id%5 != 0 {
			wb.Cols[4].Bools[r>>6] |= 1 << (uint(r) & 63)
		}
		if id%13 == 0 {
			wb.Cols[5].SetNull(r)
		} else {
			svc := services[int(id)%len(services)]
			off := len(wb.Cols[5].Arena)
			wb.Cols[5].Arena = append(wb.Cols[5].Arena, svc...)
			wb.Cols[5].Refs[r] = columnbatch.PackRef(off, len(svc))
		}
		reg := regions[int(id)%len(regions)]
		off := len(wb.Cols[6].Arena)
		wb.Cols[6].Arena = append(wb.Cols[6].Arena, reg...)
		wb.Cols[6].Refs[r] = columnbatch.PackRef(off, len(reg))
	}
	return keys, wb
}

func openTestColumnarTable(t testing.TB, cols []columnbatch.ColSpec, durability durable.DurabilityMode) *durable.Table {
	t.Helper()
	path := filepath.Join(t.TempDir(), "col.vdb")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := durable.Create(f, durable.Options{
		ColumnarCols: cols,
		Durability:   durability,
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = tbl.Close()
		_ = f.Close()
	})
	return tbl
}

func TestReplicatedColumnarVCSDEndToEndAndReplay(t *testing.T) {
	specs := vcsdTestSpecs()
	tbl := openTestColumnarTable(t, specs, durable.DurabilitySync)
	var enc ColumnarVCSDEncoder
	var applier ColumnarVCSDApplier

	// 1. Standard 4096-row batch encoded once on leader, applied on follower.
	keys, batch := makeDriverTestBatch(1, 4096)
	wire, err := enc.EncodeBatchCommand(nil, vcsdTestCommandBase(), 1, specs, keys, batch)
	if err != nil {
		t.Fatalf("EncodeBatchCommand: %v", err)
	}
	opts := ColumnarVCSDApplyOptions{
		ExpectedRelation: 1,
		ExpectedSchema:   specs,
	}
	res, err := applier.Apply(tbl, wire, opts)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if res.RowCount != 4096 || res.ColCount != uint16(len(specs)) || res.Wide {
		t.Fatalf("unexpected apply result: %+v", res)
	}
	if tbl.Len() != 4096 {
		t.Fatalf("table len = %d, want 4096", tbl.Len())
	}

	// Verify exact row/column/NULL parity via ScanColumnarInto.
	scanDst := &columnbatch.Batch{}
	seen := 0
	if err := tbl.ScanColumnarInto(nil, scanDst, func(b *columnbatch.Batch) error {
		for r := range b.Rows {
			orig := int(b.Cols[0].I64[r]) - 1
			if orig < 0 || orig >= batch.Rows {
				return fmt.Errorf("unexpected id=%d", b.Cols[0].I64[r])
			}
			if b.Cols[1].I64[r] != batch.Cols[1].I64[orig] ||
				b.Cols[2].IsNull(r) != batch.Cols[2].IsNull(orig) ||
				(!b.Cols[2].IsNull(r) && b.Cols[2].I64[r] != batch.Cols[2].I64[orig]) ||
				b.Cols[3].F64[r] != batch.Cols[3].F64[orig] ||
				b.Cols[4].Bools[r>>6]>>(uint(r)&63)&1 != batch.Cols[4].Bools[orig>>6]>>(uint(orig)&63)&1 ||
				b.Cols[5].IsNull(r) != batch.Cols[5].IsNull(orig) ||
				(!b.Cols[5].IsNull(r) && !bytes.Equal(b.Cols[5].Bytes(r), batch.Cols[5].Bytes(orig))) ||
				!bytes.Equal(b.Cols[6].Bytes(r), batch.Cols[6].Bytes(orig)) {
				return fmt.Errorf("row %d (id=%d) mismatch", r, orig+1)
			}
			seen++
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarInto: %v", err)
	}
	if seen != 4096 {
		t.Fatalf("scanned %d rows, want 4096", seen)
	}

	// 2. Idempotent replay in Upsert mode leaves table identical.
	if _, err := applier.Apply(tbl, wire, opts); err != nil {
		t.Fatalf("replay upsert: %v", err)
	}
	if tbl.Len() != 4096 {
		t.Fatalf("after replay len = %d, want 4096", tbl.Len())
	}

	// 3. Strict-insert mode rejects conflicting keys fail-closed.
	conflictOpts := opts
	conflictOpts.ConflictMode = ColumnarVCSDFailOnExisting
	if _, err := applier.Apply(tbl, wire, conflictOpts); !errors.Is(err, ErrColumnarVCSDConflict) {
		t.Fatalf("expected ErrColumnarVCSDConflict, got %v", err)
	}

	// 4. Disjoint wide batch (8192 rows across 2 chunks) merges cleanly.
	wKeys, wb := makeDriverTestWideBatch(5001, 8192)
	wWire, err := enc.EncodeWideCommand(nil, vcsdTestCommandBase(), 1, specs, wKeys, wb)
	if err != nil {
		t.Fatalf("EncodeWideCommand: %v", err)
	}
	wRes, err := applier.Apply(tbl, wWire, opts)
	if err != nil {
		t.Fatalf("Apply wide: %v", err)
	}
	if !wRes.Wide || wRes.RowCount != 8192 {
		t.Fatalf("unexpected wide result: %+v", wRes)
	}
	if tbl.Len() != 4096+8192 {
		t.Fatalf("after wide merge len = %d, want %d", tbl.Len(), 4096+8192)
	}
}

func TestReplicatedColumnarVCSDFailClosedRejections(t *testing.T) {
	specs := vcsdTestSpecs()
	tbl := openTestColumnarTable(t, specs, durable.DurabilityBufferedVisible)
	var enc ColumnarVCSDEncoder
	var applier ColumnarVCSDApplier

	keys, batch := makeDriverTestBatch(1, 64)
	wire, err := enc.EncodeBatchCommand(nil, vcsdTestCommandBase(), 2, specs, keys, batch)
	if err != nil {
		t.Fatal(err)
	}
	opts := ColumnarVCSDApplyOptions{ExpectedRelation: 2, ExpectedSchema: specs}

	// Relation mismatch.
	badRel := opts
	badRel.ExpectedRelation = 1
	if _, err := applier.Apply(tbl, wire, badRel); !errors.Is(err, ErrColumnarVCSDRelationMismatch) {
		t.Fatalf("relation mismatch: got %v", err)
	}

	// Schema mismatches: renamed column, wrong type, wrong decimal scale, missing column.
	renamed := append([]columnbatch.ColSpec(nil), specs...)
	renamed[0].Name = "user_id"
	wrongType := append([]columnbatch.ColSpec(nil), specs...)
	wrongType[3].Type = columnbatch.TypeInt64
	wrongScale := append([]columnbatch.ColSpec(nil), specs...)
	wrongScale[2].Scale = 4
	missingCol := specs[:len(specs)-1]
	for name, badSpecs := range map[string][]columnbatch.ColSpec{
		"renamed":     renamed,
		"wrong_type":  wrongType,
		"wrong_scale": wrongScale,
		"missing_col": missingCol,
	} {
		badOpts := opts
		badOpts.ExpectedSchema = badSpecs
		if _, err := applier.Apply(tbl, wire, badOpts); !errors.Is(err, ErrColumnarVCSDSchemaMismatch) {
			t.Fatalf("schema %s: got %v want ErrColumnarVCSDSchemaMismatch", name, err)
		}
	}

	// Key too large.
	tinyMax := opts
	tinyMax.MaxKeyBytes = 4
	if _, err := applier.Apply(tbl, wire, tinyMax); !errors.Is(err, ErrColumnarVCSDKeyTooLarge) {
		t.Fatalf("max key bytes: got %v", err)
	}

	// Ownership mismatch.
	ownOpts := opts
	ownOpts.PKArity = 1
	ownOpts.OwnedRange = replapply.KeyRange{
		Start: distribution.KeyspacePoint{0xFF},
		End:   distribution.KeyspaceEnd{Max: true},
	}
	if _, err := applier.Apply(tbl, wire, ownOpts); !errors.Is(err, ErrColumnarVCSDOwnership) {
		t.Fatalf("ownership mismatch: got %v", err)
	}

	// Non-columnar table rejected.
	rowPath := filepath.Join(t.TempDir(), "row.vdb")
	rf, err := os.OpenFile(rowPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	rowTbl, err := durable.Create(rf, durable.Options{Durability: durable.DurabilityBufferedVisible})
	if err != nil {
		_ = rf.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = rowTbl.Close()
		_ = rf.Close()
	}()
	if _, err := applier.Apply(rowTbl, wire, opts); !errors.Is(err, ErrColumnarVCSDNotColumnar) {
		t.Fatalf("non-columnar table: got %v", err)
	}

	// Corrupt byte rejected.
	corrupt := append([]byte(nil), wire...)
	corrupt[len(corrupt)-12] ^= 0xFF
	if _, err := applier.Apply(tbl, corrupt, opts); err == nil {
		t.Fatal("expected corrupt command to fail")
	}

	// Truncated envelope rejected.
	if _, err := applier.Apply(tbl, wire[:len(wire)/2], opts); err == nil {
		t.Fatal("expected truncated command to fail")
	}

	// Zero rows committed after all rejected attempts.
	if tbl.Len() != 0 {
		t.Fatalf("rejected commands mutated table: len=%d", tbl.Len())
	}
}

func BenchmarkReplicatedColumnarVCSDVsJSONApply4096(b *testing.B) {
	specs := vcsdTestSpecs()
	const rows = 4096
	keys, batch := makeDriverTestBatch(1, rows)

	var enc ColumnarVCSDEncoder
	vcsdWire, err := enc.EncodeBatchCommand(nil, vcsdTestCommandBase(), 1, specs, keys, batch)
	if err != nil {
		b.Fatal(err)
	}

	muts := make([]replication.Mutation, rows)
	for r := range rows {
		svc := "null"
		if !batch.Cols[5].IsNull(r) {
			svc = fmt.Sprintf(`"%s"`, batch.Cols[5].Bytes(r))
		}
		price := "null"
		if !batch.Cols[2].IsNull(r) {
			price = fmt.Sprintf("%d", batch.Cols[2].I64[r])
		}
		doc := fmt.Sprintf(
			`{"id":%d,"ts":%d,"price":%s,"latency_ms":%.2f,"ok":%t,"service":%s,"region":"%s"}`,
			batch.Cols[0].I64[r], batch.Cols[1].I64[r], price, batch.Cols[3].F64[r],
			batch.Cols[4].Bools[r>>6]>>(uint(r)&63)&1 != 0, svc, batch.Cols[6].Bytes(r),
		)
		muts[r] = replication.Mutation{Kind: replication.MutationPut, Key: keys[r], Value: []byte(doc)}
	}
	jsonCmd := vcsdTestCommandBase()
	jsonCmd.Kind = replication.CommandMutationBatch
	jsonCmd.Fingerprint = replication.Digest{1}
	jsonCmd.Batches = []replication.RelationMutationBatch{{Relation: 1, Mutations: muts}}
	jsonWire, err := replication.AppendCommand(nil, jsonCmd)
	if err != nil {
		b.Fatal(err)
	}

	b.Logf("WAL command size (4096 rows): JSON=%d B (%.2f B/row), VCSD=%d B (%.2f B/row), ratio=%.2fx",
		len(jsonWire), float64(len(jsonWire))/rows,
		len(vcsdWire), float64(len(vcsdWire))/rows,
		float64(len(jsonWire))/float64(len(vcsdWire)),
	)

	b.Run("VCSD_Apply_4096", func(b *testing.B) {
		tbl := openTestColumnarTable(b, specs, durable.DurabilityBufferedVisible)
		var applier ColumnarVCSDApplier
		opts := ColumnarVCSDApplyOptions{ExpectedRelation: 1, ExpectedSchema: specs}
		b.ReportAllocs()
		b.SetBytes(int64(len(vcsdWire)))
		for b.Loop() {
			if _, err := applier.Apply(tbl, vcsdWire, opts); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("JSON_RowCommand_ParseAndPut_4096", func(b *testing.B) {
		rowPath := filepath.Join(b.TempDir(), "row.vdb")
		rf, err := os.OpenFile(rowPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		tbl, err := durable.Create(rf, durable.Options{Durability: durable.DurabilityBufferedVisible})
		if err != nil {
			_ = rf.Close()
			b.Fatal(err)
		}
		defer func() {
			_ = tbl.Close()
			_ = rf.Close()
		}()
		var doc vibejson.Value
		b.ReportAllocs()
		b.SetBytes(int64(len(jsonWire)))
		for b.Loop() {
			view, err := replication.OpenCommand(jsonWire)
			if err != nil {
				b.Fatal(err)
			}
			it := view.RelationBatches()
			for it.Next() {
				mit := it.Batch().Mutations()
				for mit.Next() {
					m := mit.Mutation()
					if err := vibejson.Unmarshal(m.Value, &doc); err != nil {
						b.Fatal(err)
					}
					if _, err := tbl.Put(m.Key, m.Value); err != nil {
						b.Fatal(err)
					}
				}
			}
		}
	})
}
