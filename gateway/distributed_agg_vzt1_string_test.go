package gateway

import (
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb-cluster/internal/colwire"
	"github.com/thesyncim/vibedb-cluster/internal/exchange"
	"github.com/thesyncim/vibedb/query"
)

func makeStringAggTestShard(keys []string, vals []int64, keyNull, valNull []bool) colwire.Rows {
	n := len(keys)
	var rows colwire.Rows
	kCol := make([]query.Cell, n)
	vCol := make([]query.Cell, n)
	var arena []byte
	for i := range n {
		if len(keyNull) > i && keyNull[i] {
			kCol[i] = query.NullCell()
		} else {
			var err error
			arena, kCol[i], err = query.AppendTextCell(arena, keys[i])
			if err != nil {
				panic(err)
			}
		}
		if len(valNull) > i && valNull[i] {
			vCol[i] = query.NullCell()
		} else {
			vCol[i] = query.Int64Cell(vals[i])
		}
	}
	rows.SetColumn(0, kCol)
	rows.SetColumn(1, vCol)
	return rows
}

func makeStringAggTestShards(nShards, rowsPerShard, numGroups int) []colwire.Rows {
	labels := make([]string, numGroups)
	for g := range numGroups {
		switch g {
		case 0:
			labels[g] = ""
		case 1:
			labels[g] = "café-pôrto"
		default:
			labels[g] = fmt.Sprintf("region-%04d", g)
		}
	}
	shards := make([]colwire.Rows, nShards)
	for s := range nShards {
		keys := make([]string, rowsPerShard)
		vals := make([]int64, rowsPerShard)
		keyNull := make([]bool, rowsPerShard)
		valNull := make([]bool, rowsPerShard)
		for r := range rowsPerShard {
			idx := s*rowsPerShard + r
			if idx%97 == 0 {
				keyNull[r] = true
			} else {
				keys[r] = labels[idx%numGroups]
			}
			if idx%53 == 0 {
				valNull[r] = true
			} else {
				vals[r] = int64((idx%101)-50) * 7
			}
		}
		shards[s] = makeStringAggTestShard(keys, vals, keyNull, valNull)
	}
	return shards
}

func extractRowsMap(t *testing.T, r *colwire.Rows) map[string][5]string {
	t.Helper()
	out := make(map[string][5]string, r.Len())
	cols := make([][]query.Cell, r.Columns())
	for c := range cols {
		cols[c] = r.Column(c)
	}
	for i := range r.Len() {
		k := "<NULL>"
		if !cols[0][i].IsNull() {
			tb, ok := cols[0][i].TextBytes()
			if !ok {
				t.Fatalf("row %d key is not text: %v", i, cols[0][i])
			}
			k = string(tb)
		}
		var vals [5]string
		for c := range 5 {
			if cols[c+1][i].IsNull() {
				vals[c] = "<NULL>"
			} else if v, ok := cols[c+1][i].Int64(); ok {
				vals[c] = fmt.Sprintf("%d", v)
			} else if f, ok := cols[c+1][i].Float64(); ok {
				vals[c] = fmt.Sprintf("%.6f", f)
			} else {
				vals[c] = cols[c+1][i].String()
			}
		}
		out[k] = vals
	}
	return out
}

func TestPartialAggVZT1StringKeysParityAndZeroAlloc(t *testing.T) {
	spec := PartialAggSpec{
		GroupKeyCols: []int{0},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggSum, InputCol: 1},
			{Op: PartialAggMin, InputCol: 1},
			{Op: PartialAggMax, InputCol: 1},
			{Op: PartialAggAvg, InputCol: 1},
		},
	}

	shards := makeStringAggTestShards(4, 256, 16)
	var sc PartialAggScratch
	var pRows colwire.Rows
	var xcbBatches, vztBatches [4]exchange.Batch
	var xcbBuf, vztBuf [4][]byte
	for i := range shards {
		if err := ShardPartialAggregate(&pRows, &shards[i], spec, &sc); err != nil {
			t.Fatalf("shard %d XCB2 partial: %v", i, err)
		}
		xb, err := EncodePartialAggBlock(xcbBuf[i], &pRows, uint16(i), exchange.MaxBatchBytes)
		if err != nil {
			t.Fatalf("shard %d encode XCB2: %v", i, err)
		}
		xcbBuf[i], xcbBatches[i] = xb.Data, xb

		vb, used, err := ShardPartialAggregateVZT1Into(vztBuf[i], &shards[i], spec, uint16(i), &sc, nil)
		if err != nil || !used {
			t.Fatalf("shard %d encode VZT1: used=%v err=%v", i, used, err)
		}
		vztBuf[i], vztBatches[i] = vb.Data, vb
	}

	var dec exchange.BlockDecoder
	var tmp, xcbOut, vztOut colwire.Rows
	var comb PartialAggCombiner
	if _, err := ExecuteDistributedPartialAgg(&xcbOut, xcbBatches[:], spec, &comb, &dec, &tmp); err != nil {
		t.Fatalf("ExecuteDistributedPartialAgg XCB2: %v", err)
	}
	if _, err := ExecuteDistributedPartialAgg(&vztOut, vztBatches[:], spec, &comb, &dec, &tmp); err != nil {
		t.Fatalf("ExecuteDistributedPartialAgg VZT1: %v", err)
	}
	wantMap := extractRowsMap(t, &xcbOut)
	gotMap := extractRowsMap(t, &vztOut)
	if len(gotMap) != len(wantMap) {
		t.Fatalf("group count mismatch: got=%d want=%d", len(gotMap), len(wantMap))
	}
	for k, w := range wantMap {
		g, ok := gotMap[k]
		if !ok || g != w {
			t.Fatalf("group %q mismatch: got=%v want=%v", k, g, w)
		}
	}

	// Warm zero-alloc assertions on both Stage-1 encode and Stage-2 combine.
	allocsEncode := testing.AllocsPerRun(50, func() {
		vb, used, err := ShardPartialAggregateVZT1Into(vztBuf[0], &shards[0], spec, 0, &sc, nil)
		if err != nil || !used {
			t.Fatalf("alloc encode: used=%v err=%v", used, err)
		}
		vztBuf[0] = vb.Data
	})
	if allocsEncode != 0 {
		t.Fatalf("expected 0 warm allocs/op on ShardPartialAggregateVZT1Into (string keys), got %.2f", allocsEncode)
	}
	comb.Reserve(32)
	if _, err := ExecuteDistributedPartialAgg(&vztOut, vztBatches[:], spec, &comb, &dec, &tmp); err != nil {
		t.Fatalf("warmup combine: %v", err)
	}
	allocsCombine := testing.AllocsPerRun(50, func() {
		if _, err := ExecuteDistributedPartialAgg(&vztOut, vztBatches[:], spec, &comb, &dec, &tmp); err != nil {
			t.Fatalf("alloc combine: %v", err)
		}
	})
	if allocsCombine != 0 {
		t.Fatalf("expected 0 warm allocs/op on ExecuteDistributedPartialAgg (VZT1 string keys), got %.2f", allocsCombine)
	}

	// All-NULL shard + string shard merge (both orders: I64 all-null then Bytes, and Bytes all-null then Bytes).
	t.Run("all_null_promotion_both_orders", func(t *testing.T) {
		nullI64Shard := makeStringAggTestShard([]string{""}, []int64{10}, []bool{true}, []bool{false})
		bytesShard := makeStringAggTestShard([]string{"eu", "us"}, []int64{20, 30}, []bool{false, false}, []bool{false, false})
		var scA, scB PartialAggScratch
		var bufA, bufB []byte
		// Order 1: I64 all-NULL frame then Bytes frame.
		if err := scA.Reset(spec, false); err != nil {
			t.Fatal(err)
		}
		g := scA.findOrInsertSingleInt64(0, 1)
		scA.aggInt[g*5] = 1
		scA.aggFlags[g*5] = aggFlagHasValue
		scA.aggInt[g*5+1] = 10
		scA.aggFlags[g*5+1] = aggFlagHasValue
		scA.aggInt[g*5+2] = 10
		scA.aggFlags[g*5+2] = aggFlagHasValue
		scA.aggInt[g*5+3] = 10
		scA.aggFlags[g*5+3] = aggFlagHasValue
		scA.aggInt[g*5+4] = 10
		scA.aggCnt[g*5+4] = 1
		scA.aggFlags[g*5+4] = aggFlagHasValue
		bI64Null, usedA, err := scA.EncodePartialAggVZT1Into(bufA, 0, nil)
		if err != nil || !usedA {
			t.Fatalf("encode I64 all-null: used=%v err=%v", usedA, err)
		}
		bBytes, usedB, err := ShardPartialAggregateVZT1Into(bufB, &bytesShard, spec, 1, &scB, nil)
		if err != nil || !usedB {
			t.Fatalf("encode bytes: used=%v err=%v", usedB, err)
		}
		var out colwire.Rows
		var c PartialAggCombiner
		if _, err := ExecuteDistributedPartialAgg(&out, []exchange.Batch{bI64Null, bBytes}, spec, &c, &dec, &tmp); err != nil {
			t.Fatalf("merge I64-null then bytes: %v", err)
		}
		m := extractRowsMap(t, &out)
		if len(m) != 3 || m["<NULL>"][1] != "10" || m["eu"][1] != "20" || m["us"][1] != "30" {
			t.Fatalf("unexpected merged map (I64-null->bytes): %+v", m)
		}

		// Order 2: Bytes all-NULL frame then Bytes frame.
		bBytesNull, usedN, err := ShardPartialAggregateVZT1Into(nil, &nullI64Shard, spec, 0, &scA, nil)
		if err != nil || !usedN {
			t.Fatalf("encode bytes all-null: used=%v err=%v", usedN, err)
		}
		if _, err := ExecuteDistributedPartialAgg(&out, []exchange.Batch{bBytesNull, bBytes}, spec, &c, &dec, &tmp); err != nil {
			t.Fatalf("merge bytes-null then bytes: %v", err)
		}
		m2 := extractRowsMap(t, &out)
		if len(m2) != 3 || m2["<NULL>"][1] != "10" || m2["eu"][1] != "20" || m2["us"][1] != "30" {
			t.Fatalf("unexpected merged map (bytes-null->bytes): %+v", m2)
		}

		// Order 3: Bytes all-NULL frame then non-NULL I64 frame (singleStrKey -> singleKey).
		var intShard colwire.Rows
		intShard.SetColumn(0, []query.Cell{query.Int64Cell(7)})
		intShard.SetColumn(1, []query.Cell{query.Int64Cell(99)})
		bInt, usedI, err := ShardPartialAggregateVZT1Into(nil, &intShard, spec, 1, &scB, nil)
		if err != nil || !usedI {
			t.Fatalf("encode int: used=%v err=%v", usedI, err)
		}
		if _, err := ExecuteDistributedPartialAgg(&out, []exchange.Batch{bBytesNull, bInt}, spec, &c, &dec, &tmp); err != nil {
			t.Fatalf("merge bytes-null then int: %v", err)
		}
		if out.Len() != 2 {
			t.Fatalf("expected 2 groups for bytes-null->int, got %d", out.Len())
		}
	})

	// SelMask pushdown skips unselected partial groups.
	t.Run("selmask_pushdown", func(t *testing.T) {
		sub := makeStringAggTestShard([]string{"a", "b", "c"}, []int64{10, 20, 30}, nil, nil)
		var s PartialAggScratch
		vb, used, err := ShardPartialAggregateVZT1Into(nil, &sub, spec, 0, &s, &VZT1PushdownOpts{
			SelMask: []byte{0b0000_0101}, // keep rows 0 ("a") and 2 ("c")
		})
		if err != nil || !used {
			t.Fatalf("encode with SelMask: used=%v err=%v", used, err)
		}
		var out colwire.Rows
		var c PartialAggCombiner
		if _, err := ExecuteDistributedPartialAgg(&out, []exchange.Batch{vb}, spec, &c, &dec, &tmp); err != nil {
			t.Fatalf("combine with SelMask: %v", err)
		}
		m := extractRowsMap(t, &out)
		if len(m) != 2 || m["a"][1] != "10" || m["c"][1] != "30" {
			t.Fatalf("SelMask mismatch: %+v", m)
		}
	})

	// Mixed string + int64 keys promote cleanly to general table (XCB2 fallback).
	t.Run("mixed_type_promotion_to_general", func(t *testing.T) {
		var mixed colwire.Rows
		var arena []byte
		var s0, s1 query.Cell
		var err error
		arena, s0, err = query.AppendTextCell(arena, "alpha")
		if err != nil {
			t.Fatal(err)
		}
		arena, s1, err = query.AppendTextCell(arena, "beta")
		if err != nil {
			t.Fatal(err)
		}
		mixed.SetColumn(0, []query.Cell{s0, s1, query.Int64Cell(42)})
		mixed.SetColumn(1, []query.Cell{query.Int64Cell(1), query.Int64Cell(2), query.Int64Cell(3)})
		var s PartialAggScratch
		_, used, err := ShardPartialAggregateVZT1Into(nil, &mixed, spec, 0, &s, nil)
		if err != nil {
			t.Fatalf("mixed ShardPartialAggregateVZT1Into err: %v", err)
		}
		if used {
			t.Fatalf("expected used=false (general fallback) for mixed string+int64 keys")
		}
		if s.numGroups != 3 {
			t.Fatalf("expected 3 groups after promotion, got %d", s.numGroups)
		}
	})
}

func FuzzPartialAggVZT1StringKeys(f *testing.F) {
	spec := PartialAggSpec{
		GroupKeyCols: []int{0},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggSum, InputCol: 1},
		},
	}
	seedRows := makeStringAggTestShard([]string{"eu", "", "café"}, []int64{10, 20, -5}, []bool{false, true, false}, nil)
	var sc PartialAggScratch
	vb, used, err := ShardPartialAggregateVZT1Into(nil, &seedRows, spec, 0, &sc, nil)
	if err == nil && used {
		f.Add(vb.Data)
	}
	// Truncated header / garbage seed.
	var bad [32]byte
	copy(bad[:], "VZT1")
	binary.LittleEndian.PutUint16(bad[8:10], 2)
	f.Add(bad[:])

	f.Fuzz(func(t *testing.T, data []byte) {
		var comb PartialAggCombiner
		if err := comb.Reset(spec, true); err != nil {
			t.Fatal(err)
		}
		lim := VZT1Limits{MaxCols: uint16(spec.PartialWidth()), MaxFrameBytes: max(len(data), 1), MaxRows: 1024}
		_ = comb.AddPartialVZT1Stream(data, lim)
	})
}

func BenchmarkDistributedPartialAggStringKeys(b *testing.B) {
	const (
		nShards      = 16
		rowsPerShard = 4096
		numGroups    = 1024
	)
	spec := PartialAggSpec{
		GroupKeyCols: []int{0},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggSum, InputCol: 1},
			{Op: PartialAggMin, InputCol: 1},
			{Op: PartialAggMax, InputCol: 1},
			{Op: PartialAggAvg, InputCol: 1},
		},
	}
	shards := makeStringAggTestShards(nShards, rowsPerShard, numGroups)
	var sc PartialAggScratch
	var pRows colwire.Rows
	var xcbBatches, vztBatches [nShards]exchange.Batch
	var xcbBuf, vztBuf [nShards][]byte
	var xcbBytes, vztBytes int64
	for i := range shards {
		if err := ShardPartialAggregate(&pRows, &shards[i], spec, &sc); err != nil {
			b.Fatal(err)
		}
		xb, err := EncodePartialAggBlock(xcbBuf[i], &pRows, uint16(i), exchange.MaxBatchBytes)
		if err != nil {
			b.Fatal(err)
		}
		xcbBuf[i], xcbBatches[i] = xb.Data, xb
		xcbBytes += int64(len(xb.Data))

		vb, used, err := ShardPartialAggregateVZT1Into(vztBuf[i], &shards[i], spec, uint16(i), &sc, nil)
		if err != nil || !used {
			b.Fatalf("ShardPartialAggregateVZT1Into: used=%v err=%v", used, err)
		}
		vztBuf[i], vztBatches[i] = vb.Data, vb
		vztBytes += int64(len(vb.Data))
	}

	report := func(b *testing.B, wireBytes int64) {
		el := b.Elapsed().Seconds()
		totOps := float64(b.N)
		totRows := totOps * float64(nShards*rowsPerShard)
		b.ReportMetric(el*1e9/totRows, "ns/row")
		b.ReportMetric(float64(wireBytes)/float64(nShards*rowsPerShard), "wire_B/row")
		b.ReportMetric((totOps*float64(wireBytes))/el/(1<<30), "GB/s")
		b.ReportMetric(float64(wireBytes), "wire_B")
	}

	b.Run("XCB2_Str_16x4096_g1024", func(b *testing.B) {
		var dec exchange.BlockDecoder
		var tmp, out colwire.Rows
		var comb PartialAggCombiner
		comb.Reserve(numGroups)
		b.ReportAllocs()
		b.SetBytes(xcbBytes)
		for b.Loop() {
			if _, err := ExecuteDistributedPartialAgg(&out, xcbBatches[:], spec, &comb, &dec, &tmp); err != nil {
				b.Fatal(err)
			}
		}
		report(b, xcbBytes)
	})
	b.Run("VZT1_Str_16x4096_g1024", func(b *testing.B) {
		var dec exchange.BlockDecoder
		var tmp, out colwire.Rows
		var comb PartialAggCombiner
		comb.Reserve(numGroups)
		b.ReportAllocs()
		b.SetBytes(vztBytes)
		for b.Loop() {
			if _, err := ExecuteDistributedPartialAgg(&out, vztBatches[:], spec, &comb, &dec, &tmp); err != nil {
				b.Fatal(err)
			}
		}
		report(b, vztBytes)
	})
}

var _ = math.IsNaN
