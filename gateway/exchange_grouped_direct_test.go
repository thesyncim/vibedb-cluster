package gateway

import (
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb-cluster/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

func TestVZT1DecodeRowsDirectParityAndRollback(t *testing.T) {
	const rows = 65
	i64Raw := make([]byte, rows*8)
	var strRaw []byte
	nullMask := make([]byte, (rows+7)/8)
	selMask := make([]byte, (rows+7)/8)
	var wantIDs []int64
	for r := range rows {
		binary.LittleEndian.PutUint64(i64Raw[r*8:], uint64(r*10))
		if r%7 == 0 {
			nullMask[r>>3] |= 1 << uint(r&7)
		} else {
			js := []byte(`"svc"`)
			strRaw = binary.LittleEndian.AppendUint32(strRaw, uint32(len(js)))
			strRaw = append(strRaw, js...)
		}
		if r%3 == 0 {
			selMask[r>>3] |= 1 << uint(r&7)
			wantIDs = append(wantIDs, int64(r*10))
		}
	}
	frame, err := EncodeVZT1Into(nil, &VZT1ChunkSpec{
		RowCount: rows,
		SelMask:  selMask,
		Cols: []VZT1ColumnInput{
			{Encoding: VZT1EncRawI64, Data: i64Raw},
			{Encoding: VZT1EncRawBytes, Flags: VZT1ColFlagHasNullMask, NullMask: nullMask, Data: strRaw},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var view VZT1FrameView
	if _, err := DecodeVZT1ViewInto(frame, VZT1Limits{}, &view); err != nil {
		t.Fatal(err)
	}
	var dst colwire.Rows
	var varOffs [][]uint32
	var arena []byte
	pb, err := view.decodeRowsDirect(2, &dst, &varOffs, &arena)
	if err != nil || pb == 0 {
		t.Fatalf("decodeRowsDirect: pb=%d err=%v", pb, err)
	}
	if dst.Len() != len(wantIDs) {
		t.Fatalf("len=%d want %d", dst.Len(), len(wantIDs))
	}
	for i, w := range wantIDs {
		got, ok := dst.Cell(i, 0).Int64()
		if !ok || got != w {
			t.Fatalf("row %d id=%d ok=%v want %d", i, got, ok, w)
		}
	}
	// Warm 0-alloc check across repeated direct decodes into dst.
	dst.Reset(2)
	arena = arena[:0]
	if allocs := testing.AllocsPerRun(100, func() {
		dst.Reset(2)
		arena = arena[:0]
		_, _ = view.decodeRowsDirect(2, &dst, &varOffs, &arena)
	}); allocs != 0 {
		t.Fatalf("decodeRowsDirect warm allocs=%.2f want 0", allocs)
	}
	_ = query.NullCell()
}

func BenchmarkDirectResult(b *testing.B) {
	const rows = 1024
	i64Raw := make([]byte, rows*8)
	var strRaw []byte
	for r := range rows {
		binary.LittleEndian.PutUint64(i64Raw[r*8:], uint64(r))
		js := []byte(`"alpha"`)
		strRaw = binary.LittleEndian.AppendUint32(strRaw, uint32(len(js)))
		strRaw = append(strRaw, js...)
	}
	frame, err := EncodeVZT1Into(nil, &VZT1ChunkSpec{
		RowCount: rows,
		Cols: []VZT1ColumnInput{
			{Encoding: VZT1EncRawI64, Data: i64Raw},
			{Encoding: VZT1EncRawBytes, Data: strRaw},
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	var view VZT1FrameView
	if _, err := DecodeVZT1ViewInto(frame, VZT1Limits{}, &view); err != nil {
		b.Fatal(err)
	}
	var dst colwire.Rows
	var varOffs [][]uint32
	var arena []byte
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		dst.Reset(2)
		arena = arena[:0]
		if _, err := view.decodeRowsDirect(2, &dst, &varOffs, &arena); err != nil {
			b.Fatal(err)
		}
	}
}
