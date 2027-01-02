package colwire

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"math/rand"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibekit/crc32c"
)

func buildVCSDTestStripe(tb testing.TB, rows int) (*columnbatch.Batch, []byte) {
	tb.Helper()
	rng := rand.New(rand.NewSource(7))
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	services := []string{"api-gateway", "auth-svc", "billing-core", "search-idx"}
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "latency", Type: columnbatch.TypeFloat64},
		{Name: "ok", Type: columnbatch.TypeBool},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "price", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "note", Type: columnbatch.TypeBytes},
	}
	b := &columnbatch.Batch{}
	b.ResetSchema(specs...)
	for r := range rows {
		b.Cols[0].AppendInt64(int64(100000 + r))
		if r%17 == 0 {
			b.Cols[1].AppendNull()
		} else {
			b.Cols[1].AppendInt64(int64(500 + rng.Intn(5000)))
		}
		b.Cols[2].AppendFloat64(float64(10+rng.Intn(900)) / 10.0)
		b.Cols[3].AppendBool(r%5 != 0)
		b.Cols[4].AppendBytes([]byte(regions[r%len(regions)]))
		b.Cols[5].AppendBytes([]byte(services[rng.Intn(len(services))]))
		b.Cols[6].AppendInt64(int64(999 + r%10000))
		if r%23 == 0 {
			b.Cols[7].AppendNull()
		} else {
			b.Cols[7].AppendBytes(fmt.Appendf(nil, "https://api.example.com/v1/orders/%08d?region=%s&req=%08x", r, regions[r%len(regions)], rng.Uint32()))
		}
	}
	b.Rows = rows
	raw, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		tb.Fatalf("EncodeBatch: %v", err)
	}
	return b, raw
}

func assertBatchColsEqual(t *testing.T, want, got *columnbatch.Batch, mask uint64) {
	t.Helper()
	if got.Rows != want.Rows {
		t.Fatalf("rows=%d want %d", got.Rows, want.Rows)
	}
	wantCols := bits.OnesCount64(mask)
	if len(got.Cols) != wantCols {
		t.Fatalf("cols=%d want %d", len(got.Cols), wantCols)
	}
	gi := 0
	for m := mask; m != 0; m &= m - 1 {
		wi := bits.TrailingZeros64(m)
		wc := &want.Cols[wi]
		gc := &got.Cols[gi]
		gi++
		if gc.Name != wc.Name || gc.Type != wc.Type || gc.Scale != wc.Scale {
			t.Fatalf("col %d meta mismatch: got (%s,%v,%d) want (%s,%v,%d)",
				wi, gc.Name, gc.Type, gc.Scale, wc.Name, wc.Type, wc.Scale)
		}
		for r := range want.Rows {
			if gc.IsNull(r) != wc.IsNull(r) {
				t.Fatalf("col %s row %d null mismatch: got %v want %v", wc.Name, r, gc.IsNull(r), wc.IsNull(r))
			}
			if wc.IsNull(r) {
				continue
			}
			switch wc.Type {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
				if gc.I64[r] != wc.I64[r] {
					t.Fatalf("col %s row %d int mismatch: got %d want %d", wc.Name, r, gc.I64[r], wc.I64[r])
				}
			case columnbatch.TypeFloat64:
				if gc.F64[r] != wc.F64[r] {
					t.Fatalf("col %s row %d float mismatch: got %g want %g", wc.Name, r, gc.F64[r], wc.F64[r])
				}
			case columnbatch.TypeBool:
				if gc.Bool(r) != wc.Bool(r) {
					t.Fatalf("col %s row %d bool mismatch: got %v want %v", wc.Name, r, gc.Bool(r), wc.Bool(r))
				}
			case columnbatch.TypeBytes:
				if !bytes.Equal(gc.Bytes(r), wc.Bytes(r)) {
					t.Fatalf("col %s row %d bytes mismatch: got %q want %q", wc.Name, r, gc.Bytes(r), wc.Bytes(r))
				}
			}
		}
	}
}

func TestVCSDPassthroughRoundTripAndProjections(t *testing.T) {
	const rows = 512
	srcBatch, raw := buildVCSDTestStripe(t, rows)
	var encVS columnbatch.VerifiedStripe
	var dec VCSDDecoder
	var outBatch columnbatch.Batch

	masks := []struct {
		name string
		mask uint64
	}{
		{"zero_cols", 0},
		{"single_int", 1 << 0},
		{"single_bytes", 1 << 7},
		{"projected_3of8", (1 << 0) | (1 << 4) | (1 << 6)},
		{"projected_5of8", (1 << 1) | (1 << 2) | (1 << 3) | (1 << 5) | (1 << 7)},
		{"all_8of8", (1 << 8) - 1},
	}

	for _, tc := range masks {
		t.Run(tc.name, func(t *testing.T) {
			wire, err := AppendVCSDPassthrough(nil, raw, tc.mask, &encVS)
			if err != nil {
				t.Fatalf("AppendVCSDPassthrough: %v", err)
			}
			if !IsVCSDPassthrough(wire) {
				t.Fatal("IsVCSDPassthrough returned false")
			}
			if tc.mask == (1<<8)-1 {
				if len(wire) != vcsdHdrLen+len(raw)+vcsdTrailerLen {
					t.Fatalf("full wire len=%d want %d", len(wire), vcsdHdrLen+len(raw)+vcsdTrailerLen)
				}
			} else if len(wire) >= vcsdHdrLen+len(raw)+vcsdTrailerLen {
				t.Fatalf("projected wire len=%d should be smaller than full %d", len(wire), vcsdHdrLen+len(raw)+vcsdTrailerLen)
			}

			gotRows, rest, err := ScanVCSDPassthroughStream(wire, DecodeLimits{
				Columns: bits.OnesCount64(tc.mask),
				Rows:    rows,
				Cells:   rows * max(1, bits.OnesCount64(tc.mask)),
				Bytes:   len(wire),
			})
			if err != nil || gotRows != rows || len(rest) != 0 {
				t.Fatalf("ScanVCSDPassthroughStream: rows=%d rest=%d err=%v", gotRows, len(rest), err)
			}

			rest, err = dec.Decode(wire)
			if err != nil || len(rest) != 0 {
				t.Fatalf("Decode: rest=%d err=%v", len(rest), err)
			}
			if dec.Columns() != bits.OnesCount64(tc.mask) || dec.SourceColumns() != 8 || dec.Rows() != rows || dec.ColMask() != tc.mask {
				t.Fatalf("metadata mismatch: cols=%d srcCols=%d rows=%d mask=%#x",
					dec.Columns(), dec.SourceColumns(), dec.Rows(), dec.ColMask())
			}
			if err := dec.DecodeBatchInto(&outBatch); err != nil {
				t.Fatalf("DecodeBatchInto: %v", err)
			}
			assertBatchColsEqual(t, srcBatch, &outBatch, tc.mask)

			// Direct zero-decompress execution on VerifiedStripe for projected_3of8.
			if tc.name == "projected_3of8" {
				var sc columnbatch.CompressedOpScratch
				vals, _, _, err := dec.Stripe().DecodeInt64RangeInto(0, 100, 10, nil, nil, &sc)
				if err != nil || len(vals) != 10 || vals[0] != 100100 || vals[9] != 100109 {
					t.Fatalf("direct DecodeInt64RangeInto on CWVC stripe: vals=%v err=%v", vals, err)
				}
				sel, ok, err := dec.Stripe().FilterInt64Range(0, 100100, 100200, true, true, nil, &sc)
				if err != nil {
					t.Fatalf("direct FilterInt64Range on CWVC stripe err=%v", err)
				}
				if ok && len(sel) != 101 {
					t.Fatalf("direct FilterInt64Range on CWVC stripe: len=%d want 101", len(sel))
				}
				sel, ok, err = dec.Stripe().FilterDictEq(1, []byte("us-east-1"), nil, &sc)
				if err != nil || !ok || len(sel) != rows/4 {
					t.Fatalf("direct FilterDictEq on CWVC stripe (enc=%v): len=%d ok=%v err=%v",
						dec.Stripe().ColEncoding(1), len(sel), ok, err)
				}
			}
		})
	}
}

func TestVCSDPassthroughSkipsCorruptUnprojectedColumn(t *testing.T) {
	_, raw := buildVCSDTestStripe(t, 256)
	corrupt := append([]byte(nil), raw...)
	// Corrupt byte inside the last column ("note", col 7).
	corrupt[len(corrupt)-8] ^= 0xff

	mask := uint64((1 << 0) | (1 << 2) | (1 << 4))
	var vs columnbatch.VerifiedStripe
	// Projecting away col 7 must succeed without touching col 7's bytes or CRC.
	wire, err := AppendVCSDPassthrough(nil, corrupt, mask, &vs)
	if err != nil {
		t.Fatalf("AppendVCSDPassthrough skipping corrupt col 7 failed: %v", err)
	}
	var dec VCSDDecoder
	if _, err := dec.Decode(wire); err != nil {
		t.Fatalf("Decode projected wire failed: %v", err)
	}
	// Including col 7 must fail closed.
	if _, err := AppendVCSDPassthrough(nil, corrupt, mask|(1<<7), &vs); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("AppendVCSDPassthrough including corrupt col 7: err=%v want ErrCorrupt", err)
	}
}

func TestVCSDPassthroughDynamicAnd64Cols(t *testing.T) {
	// Test TypeDynamic round-trip.
	dynSpecs := []columnbatch.ColSpec{{Name: "dyn", Type: columnbatch.TypeDynamic}}
	db := &columnbatch.Batch{}
	db.ResetSchema(dynSpecs...)
	for r := range 16 {
		switch r % 4 {
		case 0:
			db.Cols[0].AppendDynamicInt64(int64(r * 10))
		case 1:
			db.Cols[0].AppendDynamicBytes([]byte("hello-vcsd"))
		case 2:
			db.Cols[0].AppendDynamicBool(r%8 == 2)
		case 3:
			db.Cols[0].AppendDynamicNull()
		}
	}
	db.Rows = 16
	dynRaw, err := columnbatch.EncodeBatch(nil, db)
	if err != nil {
		t.Fatalf("EncodeBatch(dynamic): %v", err)
	}
	dynWire, err := AppendVCSDPassthrough(nil, dynRaw, 1, nil)
	if err != nil {
		t.Fatalf("AppendVCSDPassthrough(dynamic): %v", err)
	}
	var dec VCSDDecoder
	if _, err := dec.Decode(dynWire); err != nil {
		t.Fatalf("Decode(dynamic): %v", err)
	}
	var out columnbatch.Batch
	if err := dec.DecodeBatchInto(&out); err != nil {
		t.Fatalf("DecodeBatchInto(dynamic): %v", err)
	}
	if out.Rows != 16 || len(out.Cols) != 1 || out.Cols[0].Type != columnbatch.TypeDynamic {
		t.Fatalf("dynamic batch mismatch: rows=%d cols=%d", out.Rows, len(out.Cols))
	}

	// Test exact 64-column boundary (bits 0 and 63 projected).
	specs64 := make([]columnbatch.ColSpec, 64)
	for i := range specs64 {
		specs64[i] = columnbatch.ColSpec{Name: fmt.Sprintf("c%d", i), Type: columnbatch.TypeInt64}
	}
	b64 := &columnbatch.Batch{}
	b64.ResetSchema(specs64...)
	for r := range 32 {
		for c := range 64 {
			b64.Cols[c].AppendInt64(int64(r*100 + c))
		}
	}
	b64.Rows = 32
	raw64, err := columnbatch.EncodeBatch(nil, b64)
	if err != nil {
		t.Fatalf("EncodeBatch(64 cols): %v", err)
	}
	mask64 := uint64(1) | (uint64(1) << 63)
	wire64, err := AppendVCSDPassthrough(nil, raw64, mask64, nil)
	if err != nil {
		t.Fatalf("AppendVCSDPassthrough(64 cols): %v", err)
	}
	if _, err := dec.Decode(wire64); err != nil {
		t.Fatalf("Decode(64 cols): %v", err)
	}
	if err := dec.DecodeBatchInto(&out); err != nil {
		t.Fatalf("DecodeBatchInto(64 cols): %v", err)
	}
	assertBatchColsEqual(t, b64, &out, mask64)

	// >64 columns must fail closed.
	specs65 := make([]columnbatch.ColSpec, 65)
	for i := range specs65 {
		specs65[i] = columnbatch.ColSpec{Name: fmt.Sprintf("c%d", i), Type: columnbatch.TypeInt64}
	}
	b65 := &columnbatch.Batch{}
	b65.ResetSchema(specs65...)
	for r := range 4 {
		for c := range 65 {
			b65.Cols[c].AppendInt64(int64(r + c))
		}
	}
	b65.Rows = 4
	raw65, err := columnbatch.EncodeBatch(nil, b65)
	if err != nil {
		t.Fatalf("EncodeBatch(65 cols): %v", err)
	}
	if _, err := AppendVCSDPassthrough(nil, raw65, 1, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("AppendVCSDPassthrough(65 cols): err=%v want ErrCorrupt", err)
	}
}

func TestVCSDPassthroughWideStripe(t *testing.T) {
	const rows = 5000 // > MaxBatchRows (4096)
	var wb columnbatch.WideBatch
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "val", Type: columnbatch.TypeInt64},
		{Name: "tag", Type: columnbatch.TypeBytes},
	}
	nw := columnbatch.NullWords(rows)
	wb.Cols = make([]columnbatch.Column, len(specs))
	for i := range specs {
		wb.Cols[i].Init(specs[i])
		wb.Cols[i].Rows = rows
		wb.Cols[i].Nulls = make([]uint64, nw)
	}
	wb.Cols[0].I64 = make([]int64, rows)
	wb.Cols[1].I64 = make([]int64, rows)
	wb.Cols[2].Refs = make([]uint64, rows)
	for r := range rows {
		wb.Cols[0].I64[r] = int64(r)
		wb.Cols[1].I64[r] = int64(r * 3)
		tag := fmt.Appendf(nil, "tag-%d", r%8)
		off := len(wb.Cols[2].Arena)
		wb.Cols[2].Arena = append(wb.Cols[2].Arena, tag...)
		wb.Cols[2].Refs[r] = columnbatch.PackRef(off, len(tag))
	}
	wb.Rows = rows
	raw, err := columnbatch.EncodeWideStripe(nil, &wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe: %v", err)
	}
	mask := uint64((1 << 0) | (1 << 2))
	wire, err := AppendVCSDPassthrough(nil, raw, mask, nil)
	if err != nil {
		t.Fatalf("AppendVCSDPassthrough(wide): %v", err)
	}
	var dec VCSDDecoder
	if _, err := dec.Decode(wire); err != nil {
		t.Fatalf("Decode(wide): %v", err)
	}
	if dec.Rows() != rows || dec.Columns() != 2 {
		t.Fatalf("wide metadata: rows=%d cols=%d", dec.Rows(), dec.Columns())
	}
	var batch columnbatch.Batch
	// DecodeBatchInto must fail closed for wide stripes (> MaxBatchRows).
	if err := dec.DecodeBatchInto(&batch); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("DecodeBatchInto(wide): err=%v want ErrCorrupt", err)
	}
	var sc columnbatch.CompressedOpScratch
	if err := dec.Stripe().DecodeWideChunkWithScratchInto(&batch, 4096, rows-4096, nil, &sc); err != nil {
		t.Fatalf("DecodeWideChunkWithScratchInto: %v", err)
	}
	if batch.Rows != rows-4096 || batch.Cols[0].I64[0] != 4096 {
		t.Fatalf("wide chunk mismatch: rows=%d firstID=%d", batch.Rows, batch.Cols[0].I64[0])
	}
}

func TestVCSDPassthroughMultiFrameStream(t *testing.T) {
	_, raw1 := buildVCSDTestStripe(t, 64)
	_, raw2 := buildVCSDTestStripe(t, 128)
	mask := uint64((1 << 0) | (1 << 4))
	var stream []byte
	var err error
	stream, err = AppendVCSDPassthrough(stream, raw1, mask, nil)
	if err != nil {
		t.Fatal(err)
	}
	stream, err = AppendVCSDPassthrough(stream, raw2, mask, nil)
	if err != nil {
		t.Fatal(err)
	}
	tail := []byte("TRAILING")
	stream = append(stream, tail...)

	gotRows, rest, err := ScanVCSDPassthroughStream(stream, DecodeLimits{
		Columns: 2,
		Rows:    192,
		Cells:   384,
		Bytes:   len(stream),
	})
	if err != nil || gotRows != 192 || !bytes.Equal(rest, tail) {
		t.Fatalf("ScanVCSDPassthroughStream: rows=%d rest=%q err=%v", gotRows, rest, err)
	}

	var dec VCSDDecoder
	cur := stream
	var seen []int
	for IsVCSDPassthrough(cur) {
		cur, err = dec.Decode(cur)
		if err != nil {
			t.Fatalf("Decode frame %d: %v", len(seen), err)
		}
		seen = append(seen, dec.Rows())
	}
	if len(seen) != 2 || seen[0] != 64 || seen[1] != 128 || !bytes.Equal(cur, tail) {
		t.Fatalf("multi-frame decode mismatch: seen=%v rest=%q", seen, cur)
	}
}

func resealCWVC(frame []byte) []byte {
	out := append([]byte(nil), frame...)
	end := len(out) - vcsdTrailerLen
	binary.LittleEndian.PutUint32(out[end:], crc32c.Checksum(out[:end]))
	return out
}

func TestVCSDPassthroughCorruptionFailClosed(t *testing.T) {
	_, raw := buildVCSDTestStripe(t, 128)
	mask := uint64((1 << 0) | (1 << 4) | (1 << 6))
	wire, err := AppendVCSDPassthrough(nil, raw, mask, nil)
	if err != nil {
		t.Fatal(err)
	}

	var dec VCSDDecoder
	checkFail := func(name string, bad []byte) {
		t.Helper()
		// Prime decoder with valid frame first to ensure Release clears on error.
		if _, err := dec.Decode(wire); err != nil {
			t.Fatalf("prime Decode: %v", err)
		}
		if _, err := dec.Decode(bad); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: err=%v want ErrCorrupt", name, err)
		}
		if dec.Rows() != 0 || dec.Columns() != 0 || dec.Payload() != nil || dec.Stripe().NumCols() != 0 {
			t.Fatalf("%s: decoder not cleared after error", name)
		}
	}

	// Every prefix truncation must fail closed.
	for i := range wire {
		checkFail(fmt.Sprintf("trunc_%d", i), wire[:i])
	}

	// Bit flips across header, payload, and trailer.
	for _, off := range []int{0, 4, 5, 6, 8, 12, 20, 22, 24, vcsdHdrLen, vcsdHdrLen + 16, len(wire) - 5, len(wire) - 1} {
		bad := append([]byte(nil), wire...)
		bad[off] ^= 0x01
		checkFail(fmt.Sprintf("flip_%d", off), bad)
	}

	// Forged outer CRC with semantic header mismatches.
	cases := []struct {
		name   string
		mutate func(b []byte) []byte
	}{
		{"bad_version", func(b []byte) []byte { b[4] = 2; return resealCWVC(b) }},
		{"nonzero_flags", func(b []byte) []byte { b[5] = 1; return resealCWVC(b) }},
		{"nonzero_reserved", func(b []byte) []byte { b[22] = 1; return resealCWVC(b) }},
		{"mismatch_colcount", func(b []byte) []byte { binary.LittleEndian.PutUint16(b[6:8], 4); return resealCWVC(b) }},
		{"mismatch_rowcount", func(b []byte) []byte { binary.LittleEndian.PutUint32(b[8:12], 129); return resealCWVC(b) }},
		{"srccols_gt_64", func(b []byte) []byte { binary.LittleEndian.PutUint16(b[20:22], 65); return resealCWVC(b) }},
		{"mask_bit_oob", func(b []byte) []byte { binary.LittleEndian.PutUint16(b[20:22], 6); return resealCWVC(b) }},
		{"bad_inner_magic", func(b []byte) []byte { b[vcsdHdrLen] = 'X'; return resealCWVC(b) }},
		{"bad_inner_dir_crc", func(b []byte) []byte { b[vcsdHdrLen+12] ^= 0xff; return resealCWVC(b) }},
		{"bad_inner_col_crc", func(b []byte) []byte { b[len(b)-vcsdTrailerLen-1] ^= 0xff; return resealCWVC(b) }},
		{"inner_trailing_garbage", func(b []byte) []byte {
			pl := binary.LittleEndian.Uint32(b[24:28])
			out := make([]byte, 0, len(b)+1)
			out = append(out, b[:len(b)-vcsdTrailerLen]...)
			out = append(out, 0xaa)
			out = append(out, b[len(b)-vcsdTrailerLen:]...)
			binary.LittleEndian.PutUint32(out[24:28], pl+1)
			return resealCWVC(out)
		}},
		{"payload_len_overflow", func(b []byte) []byte { binary.LittleEndian.PutUint32(b[24:28], 0xffffffff); return resealCWVC(b) }},
	}
	for _, tc := range cases {
		checkFail(tc.name, tc.mutate(append([]byte(nil), wire...)))
	}

	// MaxRows and MaxBytes enforcement.
	dec.MaxRows = 64
	if _, err := dec.Decode(wire); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("MaxRows=64: err=%v want ErrCorrupt", err)
	}
	dec.MaxRows = 0
	dec.MaxBytes = 32
	if _, err := dec.Decode(wire); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("MaxBytes=32: err=%v want ErrCorrupt", err)
	}
	dec.MaxBytes = 0

	// ScanVCSDPassthroughStream limit checks.
	if _, _, err := ScanVCSDPassthroughStream(wire, DecodeLimits{Columns: 2, Rows: 128, Cells: 512, Bytes: len(wire)}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("scan wrong columns: err=%v", err)
	}
	if _, _, err := ScanVCSDPassthroughStream(wire, DecodeLimits{Columns: 3, Rows: 64, Cells: 512, Bytes: len(wire)}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("scan row limit: err=%v", err)
	}
	if _, _, err := ScanVCSDPassthroughStream(wire, DecodeLimits{Columns: 3, Rows: 128, Cells: 100, Bytes: len(wire)}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("scan cell limit: err=%v", err)
	}
	if _, _, err := ScanVCSDPassthroughStream(wire, DecodeLimits{Columns: 3, Rows: 128, Cells: 512, Bytes: 32}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("scan byte limit: err=%v", err)
	}
	if _, _, err := ScanVCSDPassthroughStream([]byte("NOPE"), DecodeLimits{Columns: 3}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("scan bad magic: err=%v", err)
	}
}

func TestVCSDPassthroughZeroAllocAndRace(t *testing.T) {
	_, raw := buildVCSDTestStripe(t, 1024)
	mask := uint64((1 << 0) | (1 << 4) | (1 << 6))
	allMask := uint64((1 << 8) - 1)

	var vs columnbatch.VerifiedStripe
	dst := make([]byte, 0, len(raw)+64)
	dst, err := AppendVCSDPassthrough(dst[:0], raw, mask, &vs)
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(200, func() {
		var lerr error
		dst, lerr = AppendVCSDPassthrough(dst[:0], raw, mask, &vs)
		if lerr != nil {
			t.Fatal(lerr)
		}
	}); a != 0 {
		t.Fatalf("AppendVCSDPassthrough(projected) allocs=%.2f want 0", a)
	}

	fullDst := make([]byte, 0, len(raw)+64)
	fullDst, err = AppendVCSDPassthrough(fullDst[:0], raw, allMask, &vs)
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(200, func() {
		var lerr error
		fullDst, lerr = AppendVCSDPassthrough(fullDst[:0], raw, allMask, &vs)
		if lerr != nil {
			t.Fatal(lerr)
		}
	}); a != 0 {
		t.Fatalf("AppendVCSDPassthrough(full) allocs=%.2f want 0", a)
	}

	lim := DecodeLimits{Columns: 3, Rows: 1024, Cells: 3072, Bytes: len(dst)}
	if a := testing.AllocsPerRun(200, func() {
		if _, _, lerr := ScanVCSDPassthroughStream(dst, lim); lerr != nil {
			t.Fatal(lerr)
		}
	}); a != 0 {
		t.Fatalf("ScanVCSDPassthroughStream allocs=%.2f want 0", a)
	}

	var dec VCSDDecoder
	if _, err := dec.Decode(dst); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(200, func() {
		if _, lerr := dec.Decode(dst); lerr != nil {
			t.Fatal(lerr)
		}
	}); a != 0 {
		t.Fatalf("VCSDDecoder.Decode allocs=%.2f want 0", a)
	}

	var batch columnbatch.Batch
	if err := dec.DecodeBatchInto(&batch); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(200, func() {
		if lerr := dec.DecodeBatchInto(&batch); lerr != nil {
			t.Fatal(lerr)
		}
	}); a != 0 {
		t.Fatalf("VCSDDecoder.DecodeBatchInto allocs=%.2f want 0", a)
	}

	// Concurrent read-only decoders over the same immutable wire buffer under -race.
	wireCopy := append([]byte(nil), dst...)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var localDec VCSDDecoder
			var localBatch columnbatch.Batch
			for range 100 {
				if _, lerr := localDec.Decode(wireCopy); lerr != nil {
					t.Errorf("concurrent Decode: %v", lerr)
					return
				}
				if lerr := localDec.DecodeBatchInto(&localBatch); lerr != nil {
					t.Errorf("concurrent DecodeBatchInto: %v", lerr)
					return
				}
				if localBatch.Rows != 1024 || len(localBatch.Cols) != 3 {
					t.Errorf("concurrent batch mismatch: rows=%d cols=%d", localBatch.Rows, len(localBatch.Cols))
					return
				}
			}
		}()
	}
	wg.Wait()
}

func BenchmarkVCSDPassthroughVsCSB2AndJSON(b *testing.B) {
	const rows = 4096
	_, raw := buildVCSDTestStripe(b, rows)
	projCols := []int{0, 4, 6} // id (int64), region (dict bytes), price (decimal int64)
	mask := uint64((1 << 0) | (1 << 4) | (1 << 6))
	allMask := uint64((1 << 8) - 1)

	b.Run("CWVC_Projected_3of8_EncodeDecode", func(b *testing.B) {
		var vs columnbatch.VerifiedStripe
		var dec VCSDDecoder
		wire := make([]byte, 0, len(raw)+64)
		var err error
		wire, err = AppendVCSDPassthrough(wire[:0], raw, mask, &vs)
		if err != nil {
			b.Fatal(err)
		}
		for b.Loop() {
			wire, err = AppendVCSDPassthrough(wire[:0], raw, mask, &vs)
			if err != nil {
				b.Fatal(err)
			}
			if _, err = dec.Decode(wire); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(wire)), "wire_B/frame")
		b.ReportMetric(float64(len(wire))/float64(rows), "wire_B/row")
	})

	b.Run("CWVC_Projected_3of8_EncodeDecodeBatch", func(b *testing.B) {
		var vs columnbatch.VerifiedStripe
		var dec VCSDDecoder
		var out columnbatch.Batch
		wire := make([]byte, 0, len(raw)+64)
		var err error
		wire, err = AppendVCSDPassthrough(wire[:0], raw, mask, &vs)
		if err != nil {
			b.Fatal(err)
		}
		_, _ = dec.Decode(wire)
		_ = dec.DecodeBatchInto(&out)
		for b.Loop() {
			wire, err = AppendVCSDPassthrough(wire[:0], raw, mask, &vs)
			if err != nil {
				b.Fatal(err)
			}
			if _, err = dec.Decode(wire); err != nil {
				b.Fatal(err)
			}
			if err = dec.DecodeBatchInto(&out); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(wire)), "wire_B/frame")
	})

	b.Run("CWVC_Full_8of8_EncodeDecode", func(b *testing.B) {
		var vs columnbatch.VerifiedStripe
		var dec VCSDDecoder
		wire := make([]byte, 0, len(raw)+64)
		var err error
		wire, err = AppendVCSDPassthrough(wire[:0], raw, allMask, &vs)
		if err != nil {
			b.Fatal(err)
		}
		for b.Loop() {
			wire, err = AppendVCSDPassthrough(wire[:0], raw, allMask, &vs)
			if err != nil {
				b.Fatal(err)
			}
			if _, err = dec.Decode(wire); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(wire)), "wire_B/frame")
		b.ReportMetric(float64(len(wire))/float64(rows), "wire_B/row")
	})

	b.Run("CSB2_Projected_3of8_DecompressReencodeDecode", func(b *testing.B) {
		csbSpec := []StreamColSpec{
			{Type: StreamColInt64},
			{Type: StreamColDict, MaxDictEntries: 4096},
			{Type: StreamColInt64},
		}
		enc := NewStreamBatchEncoder(csbSpec)
		dec := NewStreamBatchDecoder(csbSpec)
		var cb columnbatch.Batch
		var out StreamBatchOutput
		strs := make([][]byte, rows)
		cols := make([]StreamColData, 3)
		wire := make([]byte, 0, len(raw)*2)
		// Warm up.
		if err := columnbatch.DecodeBatchProjectedInto(&cb, raw, projCols); err != nil {
			b.Fatal(err)
		}
		for r := range rows {
			strs[r] = cb.Cols[1].Bytes(r)
		}
		cols[0] = StreamColData{Ints: cb.Cols[0].I64}
		cols[1] = StreamColData{Strings: strs}
		cols[2] = StreamColData{Ints: cb.Cols[2].I64}
		var err error
		wire, err = enc.EncodeBatchInto(wire[:0], cols)
		if err != nil {
			b.Fatal(err)
		}
		if err := dec.DecodeBatchInto(&out, wire); err != nil {
			b.Fatal(err)
		}
		for b.Loop() {
			enc.Reset()
			dec.Reset()
			if err := columnbatch.DecodeBatchProjectedInto(&cb, raw, projCols); err != nil {
				b.Fatal(err)
			}
			for r := range rows {
				strs[r] = cb.Cols[1].Bytes(r)
			}
			cols[0] = StreamColData{Ints: cb.Cols[0].I64}
			cols[1] = StreamColData{Strings: strs}
			cols[2] = StreamColData{Ints: cb.Cols[2].I64}
			wire, err = enc.EncodeBatchInto(wire[:0], cols)
			if err != nil {
				b.Fatal(err)
			}
			if err := dec.DecodeBatchInto(&out, wire); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(wire)), "wire_B/frame")
		b.ReportMetric(float64(len(wire))/float64(rows), "wire_B/row")
	})

	b.Run("JSON_Projected_3of8_DecompressMarshalUnmarshal", func(b *testing.B) {
		type rowJSON struct {
			ID     int64  `json:"id"`
			Region string `json:"region"`
			Price  int64  `json:"price"`
		}
		var cb columnbatch.Batch
		encRows := make([]rowJSON, rows)
		decRows := make([]rowJSON, 0, rows)
		if err := columnbatch.DecodeBatchProjectedInto(&cb, raw, projCols); err != nil {
			b.Fatal(err)
		}
		for r := range rows {
			encRows[r] = rowJSON{ID: cb.Cols[0].I64[r], Region: string(cb.Cols[1].Bytes(r)), Price: cb.Cols[2].I64[r]}
		}
		wire, err := json.Marshal(encRows)
		if err != nil {
			b.Fatal(err)
		}
		for b.Loop() {
			if err := columnbatch.DecodeBatchProjectedInto(&cb, raw, projCols); err != nil {
				b.Fatal(err)
			}
			for r := range rows {
				encRows[r] = rowJSON{ID: cb.Cols[0].I64[r], Region: string(cb.Cols[1].Bytes(r)), Price: cb.Cols[2].I64[r]}
			}
			wire, err = json.Marshal(encRows)
			if err != nil {
				b.Fatal(err)
			}
			decRows = decRows[:0]
			if err := json.Unmarshal(wire, &decRows); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(wire)), "wire_B/frame")
		b.ReportMetric(float64(len(wire))/float64(rows), "wire_B/row")
	})
}
