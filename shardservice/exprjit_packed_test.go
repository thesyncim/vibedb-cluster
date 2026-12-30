package shardservice

import (
	"errors"
	"fmt"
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

func TestShardExprJITHashGroupZeroAllocWarm(t *testing.T) {
	const rows = 4096
	exec := NewShardExprJITExecutor(exprjit.DefaultCodeCacheBytes)
	defer func() { _ = exec.Close() }()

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
		t.Fatal(err)
	}

	for _, groups := range []int{15, 16, 64, 128} {
		t.Run(fmt.Sprintf("groups_%d", groups), func(t *testing.T) {
			k := make([]int64, rows)
			v := make([]int64, rows)
			want := make(map[int64]GroupAgg, groups)
			for i := range rows {
				gk := int64(i % groups)
				vv := int64(i*3 + 1)
				k[i] = gk
				v[i] = vv
				cur := want[gk]
				cur.Sum += vv
				cur.Count++
				want[gk] = cur
			}
			view := ShardColumnView{
				RowCount: rows,
				Cols:     [exprjit.MaxCols][]int64{k, v},
			}
			dst := make([]byte, 0, 8192)
			var st PartialAggStats
			dst, st, err = exec.ExecuteIRInto(dst[:0], ir, &view)
			if err != nil {
				t.Fatal(err)
			}
			if st.GroupCount != groups {
				t.Fatalf("groups=%d got GroupCount=%d", groups, st.GroupCount)
			}
			if groups < 64 && st.UsedUCT1 {
				t.Fatalf("groups=%d expected UsedUCT1=false below threshold", groups)
			}
			if groups >= 128 && !st.UsedUCT1 {
				t.Fatalf("groups=%d expected UsedUCT1=true", groups)
			}
			merged, err := MergePartialAggs([][]byte{dst})
			if err != nil {
				t.Fatal(err)
			}
			if len(merged.Groups) != len(want) {
				t.Fatalf("groups=%d merged len=%d want=%d", groups, len(merged.Groups), len(want))
			}
			for gk, wg := range want {
				if gg := merged.Groups[gk]; gg != wg {
					t.Fatalf("groups=%d key=%d got=%+v want=%+v", groups, gk, gg, wg)
				}
			}
			if a := testing.AllocsPerRun(50, func() {
				var e error
				dst, _, e = exec.ExecuteIRInto(dst[:0], ir, &view)
				if e != nil {
					t.Fatal(e)
				}
			}); a != 0 {
				t.Fatalf("groups=%d warm allocs=%.2f want 0", groups, a)
			}
		})
	}

	// Verify hashDirty recovery after a hash table overflow error.
	t.Run("overflow_recovery", func(t *testing.T) {
		overKeys := make([]int64, 5000)
		overVals := make([]int64, 5000)
		for i := range overKeys {
			overKeys[i] = int64(i)
			overVals[i] = 1
		}
		overView := ShardColumnView{
			RowCount: len(overKeys),
			Cols:     [exprjit.MaxCols][]int64{overKeys, overVals},
		}
		_, _, err := exec.ExecuteIRInto(nil, ir, &overView)
		if !errors.Is(err, ErrPartialAggHashOverflow) {
			t.Fatalf("expected ErrPartialAggHashOverflow, got %v", err)
		}
		if !exec.hashDirty {
			t.Fatal("expected hashDirty=true after overflow")
		}
		cleanView := ShardColumnView{
			RowCount: 4,
			Cols:     [exprjit.MaxCols][]int64{{10, 20, 10, 30}, {1, 2, 3, 4}},
		}
		frame, st, err := exec.ExecuteIRInto(nil, ir, &cleanView)
		if err != nil {
			t.Fatalf("post-overflow ExecuteIRInto: %v", err)
		}
		if st.GroupCount != 3 || exec.hashDirty {
			t.Fatalf("post-overflow GroupCount=%d hashDirty=%v want 3/false", st.GroupCount, exec.hashDirty)
		}
		merged, err := MergePartialAggs([][]byte{frame})
		if err != nil {
			t.Fatal(err)
		}
		if merged.Groups[10] != (GroupAgg{Sum: 4, Count: 2}) ||
			merged.Groups[20] != (GroupAgg{Sum: 2, Count: 1}) ||
			merged.Groups[30] != (GroupAgg{Sum: 4, Count: 1}) {
			t.Fatalf("post-overflow groups mismatch: %+v", merged.Groups)
		}
	})
}

func BenchmarkShardExprJITUCT1Boundary(b *testing.B) {
	for _, groups := range []int{15, 16, 17, 64, 128} {
		b.Run(fmt.Sprintf("groups_%d", groups), func(b *testing.B) {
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
			dst := make([]byte, 0, 8192)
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
