package shardservice

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb-cluster/internal/colwire"
)

func buildShardVCSDStripe(tb testing.TB, rows int) []byte {
	tb.Helper()
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "note", Type: columnbatch.TypeBytes},
	}
	b := &columnbatch.Batch{}
	b.ResetSchema(specs...)
	regions := []string{"us-east-1", "us-west-2", "eu-west-1"}
	for r := range rows {
		b.Cols[0].AppendInt64(int64(r + 1))
		b.Cols[1].AppendInt64(int64(100 + r*7))
		b.Cols[2].AppendBytes([]byte(regions[r%len(regions)]))
		b.Cols[3].AppendBytes(fmt.Appendf(nil, "payload-row-%06d", r))
	}
	b.Rows = rows
	raw, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		tb.Fatalf("EncodeBatch: %v", err)
	}
	return raw
}

func TestSQLReadVCSDPassthroughRoundTripAndZeroAlloc(t *testing.T) {
	raw1 := buildShardVCSDStripe(t, 128)
	raw2 := buildShardVCSDStripe(t, 256)
	mask := uint64((1 << 0) | (1 << 2))
	names := []string{"id", "region"}

	var vs columnbatch.VerifiedStripe
	frame, rows, err := EncodeSQLReadVCSDInto(nil, names, [][]byte{raw1, raw2}, mask, maxFrameBody+5, &vs)
	if err != nil || rows != 384 {
		t.Fatalf("EncodeSQLReadVCSDInto: rows=%d err=%v", rows, err)
	}

	var dec colwire.VCSDDecoder
	var seen []int
	cols, gotRows, err := VisitSQLReadVCSDFrames(frame, &dec, func(d *colwire.VCSDDecoder) error {
		seen = append(seen, d.Rows())
		if d.Columns() != 2 || d.ColMask() != mask {
			return errors.New("unexpected projected metadata")
		}
		return nil
	})
	if err != nil || cols != 2 || gotRows != 384 || len(seen) != 2 || seen[0] != 128 || seen[1] != 256 {
		t.Fatalf("VisitSQLReadVCSDFrames: cols=%d rows=%d seen=%v err=%v", cols, gotRows, seen, err)
	}

	// Empty stripe list produces valid ResponseRows with 0 rows.
	emptyFrame, erows, err := EncodeSQLReadVCSDInto(nil, names, nil, mask, maxFrameBody+5, &vs)
	if err != nil || erows != 0 {
		t.Fatalf("empty EncodeSQLReadVCSDInto: rows=%d err=%v", erows, err)
	}
	ecols, egot, err := VisitSQLReadVCSDFrames(emptyFrame, &dec, func(d *colwire.VCSDDecoder) error {
		return errors.New("callback should not run on empty frame")
	})
	if err != nil || ecols != 2 || egot != 0 {
		t.Fatalf("empty VisitSQLReadVCSDFrames: cols=%d rows=%d err=%v", ecols, egot, err)
	}

	// Zero-alloc warm verification for encode & visit.
	buf := make([]byte, 0, len(frame))
	buf, _, err = EncodeSQLReadVCSDInto(buf[:0], names, [][]byte{raw1, raw2}, mask, maxFrameBody+5, &vs)
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(100, func() {
		var lerr error
		buf, _, lerr = EncodeSQLReadVCSDInto(buf[:0], names, [][]byte{raw1, raw2}, mask, maxFrameBody+5, &vs)
		if lerr != nil {
			t.Fatal(lerr)
		}
	}); a != 0 {
		t.Fatalf("EncodeSQLReadVCSDInto allocs=%.2f want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, _, lerr := VisitSQLReadVCSDFrames(buf, &dec, func(*colwire.VCSDDecoder) error { return nil }); lerr != nil {
			t.Fatal(lerr)
		}
	}); a != 0 {
		t.Fatalf("VisitSQLReadVCSDFrames allocs=%.2f want 0", a)
	}

	// Concurrent consumers under -race.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var localDec colwire.VCSDDecoder
			for range 50 {
				if _, gr, lerr := VisitSQLReadVCSDFrames(frame, &localDec, func(d *colwire.VCSDDecoder) error {
					if d.Stripe().Rows() != d.Rows() {
						return errors.New("stripe row mismatch")
					}
					return nil
				}); lerr != nil || gr != 384 {
					t.Errorf("concurrent visit: rows=%d err=%v", gr, lerr)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestSQLReadVCSDPassthroughErrors(t *testing.T) {
	raw := buildShardVCSDStripe(t, 64)
	mask := uint64((1 << 0) | (1 << 2))
	names := []string{"id", "region"}
	var vs columnbatch.VerifiedStripe
	var dec colwire.VCSDDecoder

	if _, _, err := EncodeSQLReadVCSDInto(nil, []string{"only_one"}, [][]byte{raw}, mask, maxFrameBody+5, &vs); !errors.Is(err, errRowArity) {
		t.Fatalf("arity mismatch err=%v want errRowArity", err)
	}
	if _, _, err := EncodeSQLReadVCSDInto(nil, nil, [][]byte{raw}, 0, maxFrameBody+5, &vs); !errors.Is(err, errRowArity) {
		t.Fatalf("zero-name non-empty err=%v want errRowArity", err)
	}
	if _, _, err := EncodeSQLReadVCSDInto(nil, names, [][]byte{raw}, mask, 20, &vs); !errors.Is(err, errSQLReadFrameBound) {
		t.Fatalf("frame bound err=%v want errSQLReadFrameBound", err)
	}

	frame, _, err := EncodeSQLReadVCSDInto(nil, names, [][]byte{raw}, mask, maxFrameBody+5, &vs)
	if err != nil {
		t.Fatal(err)
	}
	badTrail := append([]byte(nil), frame...)
	badTrail[len(badTrail)-1] = 1
	if _, _, err := VisitSQLReadVCSDFrames(badTrail, &dec, func(*colwire.VCSDDecoder) error { return nil }); !errors.Is(err, errBadResultRows) {
		t.Fatalf("bad trailing byte err=%v want errBadResultRows", err)
	}
	badBody := append([]byte(nil), frame...)
	badBody[len(badBody)-10] ^= 0xff
	if _, _, err := VisitSQLReadVCSDFrames(badBody, &dec, func(*colwire.VCSDDecoder) error { return nil }); !errors.Is(err, errBadResultRows) {
		t.Fatalf("corrupt CWVC err=%v want errBadResultRows", err)
	}
	if _, _, err := VisitSQLReadVCSDFrames(frame[:5], &dec, func(*colwire.VCSDDecoder) error { return nil }); !errors.Is(err, errBadResultRows) {
		t.Fatalf("truncated frame err=%v want errBadResultRows", err)
	}
}
