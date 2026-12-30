package colwire

import (
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

func makeRowMask(n int, keep []int) ([]byte, int) {
	m := make([]byte, (n+7)/8)
	seen := make(map[int]bool, len(keep))
	for _, r := range keep {
		if r >= 0 && r < n && !seen[r] {
			seen[r] = true
			m[r>>3] |= 1 << uint(r&7)
		}
	}
	return m, len(seen)
}

func oracleSelectFilter(vals []int64, present []bool, keepMask []byte, skip, take int, lo, hi int64) []uint32 {
	var out []uint32
	for r, v := range vals {
		if present != nil && !present[r] {
			continue
		}
		if keepMask != nil {
			if (keepMask[r>>3]>>(uint(r)&7))&1 == 0 {
				continue
			}
		} else if r < skip || r >= skip+take {
			continue
		}
		if v >= lo && v <= hi {
			out = append(out, uint32(r))
		}
	}
	return out
}

func encodeFrameWithSelection(t testing.TB, vals []int64, present []bool, keepMask []byte, keepRows, skip, take int) []byte {
	t.Helper()
	n := len(vals)
	docs := make([][]byte, n)
	for i := range n {
		if present == nil || present[i] {
			docs[i] = fmt.Appendf(nil, `{"k":%d,"v":%d}`, i, vals[i])
		} else {
			docs[i] = fmt.Appendf(nil, `{"k":%d}`, i)
		}
	}
	_, view := buildLeafFromDocs(t, docs)
	filter, err := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/k"), []byte("/v")})
	if err != nil {
		t.Fatal(err)
	}
	var rws storeio.RawStreamWorkspace
	if rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter); ok && rows == n {
		if keepMask != nil {
			b, err := AppendPassthroughBatchRowMask(nil, rows, keepRows, keepMask, streams)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
		b, err := AppendPassthroughBatchSlice(nil, rows, skip, take, streams)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var uws storeio.UnionRawStreamWorkspace
	rows, masked, ok := uws.ExtractRawUnionStreams(&view, filter)
	if !ok || rows != n {
		t.Fatalf("ExtractRawUnionStreams: ok=%v rows=%d", ok, rows)
	}
	if keepMask != nil {
		b, err := AppendMaskedPassthroughBatchRowMask(nil, rows, keepRows, keepMask, masked)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	b, err := AppendMaskedPassthroughBatchSlice(nil, rows, skip, take, masked)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPassthroughFrameSelectionAllFixtures(t *testing.T) {
	// Fixture 1: 8-row frame keeping only last two rows {6, 7}.
	// Fixture 2: 8-row frame keeping only first and last {0, 7}.
	// Fixture 3: 8-row slice skipping 6 and taking 2.
	// Fixture 4: masked column whose first dense value is physical row 6.
	// Fixture 5: alternating multi-shape frame with distinct presence masks.
	// Fixture 6: all-null survivors.
	// Fixture 7: 65-row tail crossing 64-bit word boundary.
	t.Run("8row_keep_last_two_and_first_last_and_slice", func(t *testing.T) {
		outsideVals := []int64{100, 101, 102, 103, 104, 105, 1, 2}
		insideVals := []int64{1, 2, 3, 4, 5, 6, 100, 101}
		insideFirstLast := []int64{100, 2, 3, 4, 5, 6, 7, 101}

		for _, tc := range []struct {
			name string
			vals []int64
			keep []int
			skip int
			take int
		}{
			{"keep_6_7_outside", outsideVals, []int{6, 7}, 0, 0},
			{"keep_6_7_inside", insideVals, []int{6, 7}, 0, 0},
			{"keep_0_7_outside", []int64{1, 100, 101, 102, 103, 104, 105, 2}, []int{0, 7}, 0, 0},
			{"keep_0_7_inside", insideFirstLast, []int{0, 7}, 0, 0},
			{"slice_6_2_outside", outsideVals, nil, 6, 2},
			{"slice_6_2_inside", insideVals, nil, 6, 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var mask []byte
				var kr int
				if tc.keep != nil {
					mask, kr = makeRowMask(len(tc.vals), tc.keep)
				}
				frame := encodeFrameWithSelection(t, tc.vals, nil, mask, kr, tc.skip, tc.take)
				var dec PassthroughDecoder
				if _, err := dec.Decode(frame); err != nil {
					t.Fatalf("Decode: %v", err)
				}
				if dec.PhysicalRows() != 8 {
					t.Fatalf("PhysicalRows=%d want 8", dec.PhysicalRows())
				}
				want := oracleSelectFilter(tc.vals, nil, mask, tc.skip, tc.take, 100, 105)
				got, err := dec.FilterIntRangeInto(1, nil, 100, 105)
				if err != nil {
					t.Fatalf("FilterIntRangeInto: %v", err)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("Filter got=%v want=%v", got, want)
				}
				cnt, err := dec.CountIntRange(1, 100, 105)
				if err != nil {
					t.Fatalf("CountIntRange: %v", err)
				}
				if cnt != len(want) {
					t.Fatalf("Count got=%d want=%d", cnt, len(want))
				}
			})
		}
	})

	t.Run("masked_first_dense_row_6", func(t *testing.T) {
		const n = 10
		// Extract a valid 4-row non-affine int stream for dense values
		// {106, 107, 109, 112} and wrap it directly as a RawColMasked column
		// whose presence mask has only rows 6..9 set — guaranteeing the first
		// dense value is physical row 6.
		denseDocs := [][]byte{
			[]byte(`{"k":0,"v":106}`),
			[]byte(`{"k":1,"v":107}`),
			[]byte(`{"k":2,"v":109}`),
			[]byte(`{"k":3,"v":112}`),
		}
		_, denseView := buildLeafFromDocs(t, denseDocs)
		filter, err := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/k"), []byte("/v")})
		if err != nil {
			t.Fatal(err)
		}
		var rws storeio.RawStreamWorkspace
		drows, dstreams, ok := rws.ExtractRawColumnStreams(&denseView, filter)
		if !ok || drows != 4 {
			t.Fatalf("ExtractRawColumnStreams(4): ok=%v rows=%d", ok, drows)
		}
		keyDocs := make([][]byte, n)
		for i := range n {
			keyDocs[i] = fmt.Appendf(nil, `{"k":%d}`, i)
		}
		_, keyView := buildLeafFromDocs(t, keyDocs)
		kf, err := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/k")})
		if err != nil {
			t.Fatal(err)
		}
		var krws storeio.RawStreamWorkspace
		krows, kstreams, ok := krws.ExtractRawColumnStreams(&keyView, kf)
		if !ok || krows != n {
			t.Fatalf("ExtractRawColumnStreams(k): ok=%v rows=%d", ok, krows)
		}
		vals := []int64{0, 0, 0, 0, 0, 0, 106, 107, 109, 112}
		present := []bool{false, false, false, false, false, false, true, true, true, true}
		pMask := []byte{0b11000000, 0b00000011} // only physical rows 6, 7, 8, 9 present
		cols := []storeio.RawMaskedColumnStream{
			{MaskMode: storeio.RawColAllPresent, Stream: kstreams[0]},
			{MaskMode: storeio.RawColMasked, Present: pMask, Stream: dstreams[1]},
		}

		for _, tc := range []struct {
			name string
			keep []int
			skip int
			take int
			lo   int64
			hi   int64
		}{
			{"keep_0_1_all_null_survivors", []int{0, 1}, 0, 0, 0, 1000},
			{"keep_6_7_hit", []int{6, 7}, 0, 0, 106, 106},
			{"keep_6_only", []int{6}, 0, 0, 107, 200},
			{"slice_6_2_decode_blocks", nil, 6, 2, 106, 107},
			{"slice_0_6_all_null_survivors", nil, 0, 6, 0, 1000},
			{"slice_4_4_mixed_null", nil, 4, 4, 106, 107},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var mask []byte
				var frame []byte
				if tc.keep != nil {
					var kr int
					mask, kr = makeRowMask(n, tc.keep)
					frame, err = AppendMaskedPassthroughBatchRowMask(nil, n, kr, mask, cols)
				} else {
					frame, err = AppendMaskedPassthroughBatchSlice(nil, n, tc.skip, tc.take, cols)
				}
				if err != nil {
					t.Fatalf("append masked frame: %v", err)
				}
				var dec PassthroughDecoder
				if _, err := dec.Decode(frame); err != nil {
					t.Fatalf("Decode: %v", err)
				}
				want := oracleSelectFilter(vals, present, mask, tc.skip, tc.take, tc.lo, tc.hi)
				got, err := dec.FilterIntRangeInto(1, nil, tc.lo, tc.hi)
				if err != nil {
					t.Fatalf("FilterIntRangeInto: %v", err)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("Filter got=%v want=%v", got, want)
				}
				cnt, err := dec.CountIntRange(1, tc.lo, tc.hi)
				if err != nil {
					t.Fatalf("CountIntRange: %v", err)
				}
				if cnt != len(want) {
					t.Fatalf("Count got=%d want=%d", cnt, len(want))
				}
				if mask == nil {
					var ws PassthroughBlockScratch
					blocks, err := dec.DecodeToBlocks(nil, &ws)
					if err != nil {
						t.Fatalf("DecodeToBlocks: %v", err)
					}
					denseIdx := 0
					for r := range dec.Rows() {
						phys := tc.skip + r
						isNull := blocks[1].Nulls != nil && (blocks[1].Nulls[r>>6]>>(uint(r)&63))&1 != 0
						if isNull != !present[phys] {
							t.Fatalf("row %d (phys %d) null=%v want=%v", r, phys, isNull, !present[phys])
						}
						if !isNull {
							if blocks[1].Ints[denseIdx] != vals[phys] {
								t.Fatalf("row %d (phys %d dense %d) val=%d want=%d", r, phys, denseIdx, blocks[1].Ints[denseIdx], vals[phys])
							}
							denseIdx++
						}
					}
				}
			})
		}
	})

	t.Run("multishape_alternating_with_selection", func(t *testing.T) {
		const n = 32
		docs := make([][]byte, n)
		vals := make([]int64, n)
		present := make([]bool, n)
		for i := range n {
			// Non-affine sequence so RawStreamRankAffine is not emitted.
			v := int64(10 + i*10 + (i*i)%17)
			vals[i] = v
			if i%2 == 0 {
				docs[i] = fmt.Appendf(nil, `{"k":%d,"v":%d,"a":%d}`, i, v, i*3+(i%5))
				present[i] = true
			} else {
				docs[i] = fmt.Appendf(nil, `{"k":%d,"v":%d,"b":"x"}`, i, v)
				present[i] = true
			}
		}
		_, view := buildLeafFromDocs(t, docs)
		filter, err := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/k"), []byte("/v"), []byte("/a"), []byte("/b")})
		if err != nil {
			t.Fatal(err)
		}
		var uws storeio.UnionRawStreamWorkspace
		mb, ok := uws.ExtractRawMultiShapeStreams(&view, filter)
		if !ok {
			t.Fatal("expected ExtractRawMultiShapeStreams=true")
		}
		mask, kr := makeRowMask(n, []int{30, 31})
		frame, err := AppendMultiShapePassthroughBatchRowMask(nil, kr, mask, mb)
		if err != nil {
			t.Fatal(err)
		}
		var dec PassthroughDecoder
		if _, err := dec.Decode(frame); err != nil {
			t.Fatal(err)
		}
		if dec.PhysicalRows() != n || dec.Rows() != 2 {
			t.Fatalf("phys=%d rows=%d want %d,2", dec.PhysicalRows(), dec.Rows(), n)
		}
		// Match row 30 (inside emitted set) and earlier rows (outside emitted set).
		got, err := dec.FilterIntRangeInto(1, nil, 100, 400)
		if err != nil {
			t.Fatal(err)
		}
		want := oracleSelectFilter(vals, present, mask, 0, 0, 100, 400)
		if !slices.Equal(got, want) {
			t.Fatalf("multishape Filter got=%v want=%v", got, want)
		}
		cnt, err := dec.CountIntRange(1, 100, 400)
		if err != nil {
			t.Fatal(err)
		}
		if cnt != len(want) {
			t.Fatalf("multishape Count got=%d want=%d", cnt, len(want))
		}
		// Match only outside emitted set -> 0.
		gotOut, err := dec.FilterIntRangeInto(1, nil, 10, 290)
		if err != nil {
			t.Fatal(err)
		}
		if len(gotOut) != 0 {
			t.Fatalf("expected 0 outside matches, got %v", gotOut)
		}
	})

	t.Run("65_row_tail_crossing_word_boundary", func(t *testing.T) {
		const n = 65
		vals := make([]int64, n)
		for i := range n {
			vals[i] = int64(i)
		}
		mask, kr := makeRowMask(n, []int{0, 63, 64})
		frame := encodeFrameWithSelection(t, vals, nil, mask, kr, 0, 0)
		var dec PassthroughDecoder
		if _, err := dec.Decode(frame); err != nil {
			t.Fatal(err)
		}
		got, err := dec.FilterIntRangeInto(1, nil, 0, 64)
		if err != nil {
			t.Fatal(err)
		}
		want := []uint32{0, 63, 64}
		if !slices.Equal(got, want) {
			t.Fatalf("65-row Filter got=%v want=%v", got, want)
		}
		cnt, err := dec.CountIntRange(1, 0, 64)
		if err != nil {
			t.Fatal(err)
		}
		if cnt != 3 {
			t.Fatalf("65-row Count got=%d want 3", cnt)
		}
		// Warm 0-alloc check.
		var dst []uint32
		dst, _ = dec.FilterIntRangeInto(1, dst[:0], 0, 64)
		if allocs := testing.AllocsPerRun(100, func() {
			dst, _ = dec.FilterIntRangeInto(1, dst[:0], 0, 64)
			_, _ = dec.CountIntRange(1, 0, 64)
		}); allocs != 0 {
			t.Fatalf("warm selection Filter+Count allocs=%.2f want 0", allocs)
		}
	})
}

func BenchmarkFrameSelection(b *testing.B) {
	const n = 65
	vals := make([]int64, n)
	for i := range n {
		vals[i] = int64(i)
	}
	mask, kr := makeRowMask(n, []int{0, 31, 63, 64})
	frame := encodeFrameWithSelection(b, vals, nil, mask, kr, 0, 0)
	var dec PassthroughDecoder
	if _, err := dec.Decode(frame); err != nil {
		b.Fatal(err)
	}
	var dst []uint32
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		var err error
		dst, err = dec.FilterIntRangeInto(1, dst[:0], 0, 64)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := dec.CountIntRange(1, 0, 64); err != nil {
			b.Fatal(err)
		}
	}
	_ = dst
}

func FuzzPassthroughFrameSelection(f *testing.F) {
	f.Add(uint8(8), uint8(0), uint8(0xc0), uint8(6), uint8(2), int64(10), int64(50), []byte{0x01, 0x02})
	f.Add(uint8(16), uint8(1), uint8(0x81), uint8(4), uint8(5), int64(-20), int64(200), []byte("CWPT\x01\x00"))
	f.Add(uint8(65), uint8(0), uint8(0xff), uint8(60), uint8(5), int64(0), int64(64), []byte("CWPT\x01\x20"))

	f.Fuzz(func(t *testing.T, rawN uint8, mode uint8, maskSeed uint8, rawSkip uint8, rawTake uint8, lo, hi int64, rawMut []byte) {
		// 1. Arbitrary raw bytes must fail closed without panicking.
		var rawDec PassthroughDecoder
		rawDec.MaxRows = 4096
		rawDec.MaxBytes = 1 << 20
		_, _ = rawDec.Decode(rawMut)
		rawDec.Release()

		// 2. Structured frame selection parity against oracleSelectFilter.
		n := 1 + int(rawN%72)
		vals := make([]int64, n)
		for i := range n {
			vals[i] = int64(i*7 + (i*i)%13)
		}
		if lo > hi {
			lo, hi = hi, lo
		}
		var mask []byte
		var kr, skip, take int
		if mode&1 == 0 {
			var keep []int
			for r := range n {
				if ((int(maskSeed) + r*31) & 3) == 0 {
					keep = append(keep, r)
				}
			}
			if len(keep) == 0 {
				keep = append(keep, n-1)
			}
			mask, kr = makeRowMask(n, keep)
		} else {
			skip = int(rawSkip) % n
			take = 1 + int(rawTake)%(n-skip)
		}
		frame := encodeFrameWithSelection(t, vals, nil, mask, kr, skip, take)
		var dec PassthroughDecoder
		if _, err := dec.Decode(frame); err != nil {
			t.Fatalf("Decode valid frame: %v", err)
		}
		if dec.Column(1).IsIntStream() {
			want := oracleSelectFilter(vals, nil, mask, skip, take, lo, hi)
			got, err := dec.FilterIntRangeInto(1, nil, lo, hi)
			if err != nil {
				t.Fatalf("FilterIntRangeInto(n=%d kind=%d): %v", n, dec.Column(1).Kind(), err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("Filter mismatch: n=%d mode=%d skip=%d take=%d got=%v want=%v", n, mode, skip, take, got, want)
			}
			cnt, err := dec.CountIntRange(1, lo, hi)
			if err != nil {
				t.Fatalf("CountIntRange: %v", err)
			}
			if cnt != len(want) {
				t.Fatalf("Count mismatch: got=%d want=%d", cnt, len(want))
			}
		}
		if mask == nil {
			var ws PassthroughBlockScratch
			blocks, err := dec.DecodeToBlocks(nil, &ws)
			if err != nil {
				t.Fatalf("DecodeToBlocks: %v", err)
			}
			if blocks[1].Kind == storeio.ColumnBlockInts {
				for r := range take {
					if blocks[1].Ints[r] != vals[skip+r] {
						t.Fatalf("DecodeToBlocks row %d got=%d want=%d", r, blocks[1].Ints[r], vals[skip+r])
					}
				}
			}
		}
		// Single-bit flip in encoded frame must not panic.
		if len(frame) > 0 && len(rawMut) > 0 {
			mut := append([]byte(nil), frame...)
			mut[int(rawMut[0])%len(mut)] ^= 0x01 | rawMut[0]
			var mdec PassthroughDecoder
			_, _ = mdec.Decode(mut)
		}
	})
}
