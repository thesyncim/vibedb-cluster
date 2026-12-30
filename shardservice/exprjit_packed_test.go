package shardservice

import (
	"math"
	"testing"

	exprjit "github.com/thesyncim/vibeexpr"
)

func TestShardExprJITPackedFORParityAndZeroAlloc(t *testing.T) {
	const rows = 4096
	const bw = 8
	const base int64 = 1000
	packed := make([]byte, rows)
	plain := make([]int64, rows)
	for i := range rows {
		off := uint8(i % 256)
		packed[i] = off
		plain[i] = base + int64(off)
	}

	exec := NewShardExprJITExecutor(exprjit.DefaultCodeCacheBytes)
	defer func() { _ = exec.Close() }()

	// Typed reference IR: SUM(col0) WHERE col0 >= 1050.
	plainProg := exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(1050),
			exprjit.Binary(exprjit.OpGe, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  0,
		Sink:       exprjit.SinkSumI64,
		FloatMode:  exprjit.FloatStrict,
	}
	plainIR, err := exprjit.EncodeIRFrame(nil, &plainProg)
	if err != nil {
		t.Fatal(err)
	}
	plainView := ShardColumnView{
		RowCount: rows,
		Cols:     [exprjit.MaxCols][]int64{plain},
	}
	plainFrame, plainStats, err := exec.ExecuteIRInto(nil, plainIR, &plainView)
	if err != nil {
		t.Fatalf("plain ExecuteIRInto: %v", err)
	}
	if plainStats.UsedPackedInput {
		t.Fatal("expected UsedPackedInput=false on plain input")
	}

	// Packed FOR IR: ColRefFOR(0, bw=8, 0) + 1000.
	packedProg := exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRefFOR(0, bw, 0),
			exprjit.ConstI64(base),
			exprjit.Binary(exprjit.OpAdd, 0, 1),
			exprjit.ConstI64(1050),
			exprjit.Binary(exprjit.OpGe, 2, 3),
		},
		FilterNode: 4,
		ValueNode:  2,
		Sink:       exprjit.SinkSumI64,
		FloatMode:  exprjit.FloatStrict,
	}
	packedIR, err := exprjit.EncodeIRFrame(nil, &packedProg)
	if err != nil {
		t.Fatal(err)
	}
	packedView := ShardColumnView{
		RowCount:       rows,
		CompressedCols: [exprjit.MaxCols][]byte{packed},
	}
	packedFrame, packedStats, err := exec.ExecuteIRInto(nil, packedIR, &packedView)
	if err != nil {
		t.Fatalf("packed ExecuteIRInto: %v", err)
	}
	if !packedStats.UsedPackedInput {
		t.Fatal("expected UsedPackedInput=true on packed FOR input")
	}

	var want, got MergedScalarAgg
	if err := want.MergePartial(plainFrame); err != nil {
		t.Fatal(err)
	}
	if err := got.MergePartial(packedFrame); err != nil {
		t.Fatal(err)
	}
	if want.Count != got.Count || want.SumI64 != got.SumI64 {
		t.Fatalf("packed vs plain mismatch: got=(count=%d,sum=%d) want=(count=%d,sum=%d)",
			got.Count, got.SumI64, want.Count, want.SumI64)
	}

	// Warm 0-alloc check on packed ExecuteIRInto.
	outBuf := make([]byte, 0, 128)
	outBuf, _, err = exec.ExecuteIRInto(outBuf[:0], packedIR, &packedView)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		var e error
		outBuf, _, e = exec.ExecuteIRInto(outBuf[:0], packedIR, &packedView)
		if e != nil {
			t.Fatal(e)
		}
	}); allocs != 0 {
		t.Fatalf("packed ExecuteIRInto warm allocs=%.2f want 0", allocs)
	}
	_ = math.NaN
}

func BenchmarkShardExprJITUCT1Boundary(b *testing.B) {
	for _, groups := range []int{15, 16, 17} {
		b.Run("groups_"+string(rune('0'+groups/10))+string(rune('0'+groups%10)), func(b *testing.B) {
			const rows = 4096
			k := make([]int64, rows)
			v := make([]int64, rows)
			for i := range rows {
				k[i] = int64(i % groups)
				v[i] = int64(i*3 + 1)
			}
			view := ShardColumnView{
				RowCount: rows,
				Cols:     [exprjit.MaxCols][]int64{k, v},
			}
			prog := exprjit.Program{
				NumCols: 2,
				Nodes: []exprjit.Node{
					exprjit.ColRef(1),
				},
				FilterNode: -1,
				ValueNode:  0,
				GroupCol:   0,
				MaxGroups:  1024,
				Sink:       exprjit.SinkHashGroupSum,
				FloatMode:  exprjit.FloatStrict,
			}
			ir, err := exprjit.EncodeIRFrame(nil, &prog)
			if err != nil {
				b.Fatal(err)
			}
			exec := NewShardExprJITExecutor(exprjit.DefaultCodeCacheBytes)
			defer func() { _ = exec.Close() }()
			dst := make([]byte, 0, 2048)
			dst, st, err := exec.ExecuteIRInto(dst[:0], ir, &view)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(st.OutBytes), "out_B")
			b.ResetTimer()
			b.ReportAllocs()
			for b.Loop() {
				dst, st, err = exec.ExecuteIRInto(dst[:0], ir, &view)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
