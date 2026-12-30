package gateway

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
)

func resignVZT1(b []byte) []byte {
	binary.LittleEndian.PutUint32(b[vzt1HeaderCRCOff:vzt1HeaderLen], crc32.Checksum(b[:vzt1HeaderCRCOff], vzt1CRC32CTable))
	binary.LittleEndian.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], vzt1CRC32CTable))
	return b
}

func TestVZT1Directory8ByteSavingsAndValidation(t *testing.T) {
	// 1. Exact structural byte formula: 32 (header) + 8*C (dir) + 4 (trailer) = 36 + 8*C.
	for _, tc := range []struct {
		cols int
		want int
	}{
		{1, 44},
		{8, 100},
		{32, 292},
		{256, 2084},
	} {
		cols := make([]VZT1ColumnInput, tc.cols)
		for i := range cols {
			cols[i] = VZT1ColumnInput{Encoding: VZT1EncRawI64, Flags: VZT1ColFlagEmpty}
		}
		frame, err := EncodeVZT1Into(nil, &VZT1ChunkSpec{RowCount: 0, Cols: cols})
		if err != nil {
			t.Fatalf("cols=%d EncodeVZT1Into: %v", tc.cols, err)
		}
		if len(frame) != tc.want {
			t.Fatalf("cols=%d frame len=%d want %d (expected exact 12*C savings vs 36+20*C)", tc.cols, len(frame), tc.want)
		}
		var view VZT1FrameView
		rest, err := DecodeVZT1ViewInto(frame, VZT1Limits{}, &view)
		if err != nil || len(rest) != 0 || int(view.ColCount) != tc.cols || view.Version != 2 {
			t.Fatalf("cols=%d decode: err=%v rest=%d colCount=%d ver=%d", tc.cols, err, len(rest), view.ColCount, view.Version)
		}
	}

	// 2. Reject legacy v1 frame explicitly with ErrVZT1BadVersion.
	good, err := EncodeVZT1Into(nil, &VZT1ChunkSpec{
		RowCount: 4,
		Cols: []VZT1ColumnInput{
			{Encoding: VZT1EncRawI64, Data: makeVZT1TestI64Bytes([]int64{1, 2, 3, 4})},
			{Encoding: VZT1EncRawBytes, Flags: VZT1ColFlagEmpty},
			{Encoding: VZT1EncRawBytes, Flags: VZT1ColFlagAllNull},
			{Encoding: VZT1EncRawI64, Flags: VZT1ColFlagHasNullMask, NullMask: []byte{0x02}, Data: makeVZT1TestI64Bytes([]int64{10, 0, 30, 40})},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	v1 := append([]byte(nil), good...)
	v1[4] = 1
	resignVZT1(v1)
	var view VZT1FrameView
	if _, err := DecodeVZT1ViewInto(v1, VZT1Limits{}, &view); !errors.Is(err, ErrVZT1BadVersion) {
		t.Fatalf("legacy v1 frame got err=%v want ErrVZT1BadVersion", err)
	}

	// 3. Repeated zero-length ends decode cleanly and preserve nil Data.
	if _, err := DecodeVZT1ViewInto(good, VZT1Limits{}, &view); err != nil {
		t.Fatalf("good decode after error failed: %v", err)
	}
	if view.Cols[1].Data != nil || view.Cols[2].Data != nil {
		t.Fatalf("expected nil Data for empty/all-null cols")
	}
	if !bytes.Equal(view.Cols[3].NullMask, []byte{0x02}) || len(view.Cols[3].Data) != 32 {
		t.Fatalf("unexpected col 3 mask/data lengths: %d/%d", len(view.Cols[3].NullMask), len(view.Cols[3].Data))
	}

	// 4. Re-signed structural mutations must all fail with ErrVZT1BadDescriptor.
	mutations := []struct {
		name string
		fn   func([]byte)
	}{
		{"nonzero_reserved", func(b []byte) { b[vzt1HeaderLen+3] = 1 }},
		{"non_monotonic_end", func(b []byte) { binary.LittleEndian.PutUint32(b[vzt1HeaderLen+8+4:], 4) }},
		{"end_past_payload", func(b []byte) { binary.LittleEndian.PutUint32(b[vzt1HeaderLen+24+4:], 9999) }},
		{"last_end_short_of_payload", func(b []byte) { binary.LittleEndian.PutUint32(b[vzt1HeaderLen+24+4:], 60) }},
		{"empty_col_nonzero_data", func(b []byte) { binary.LittleEndian.PutUint32(b[vzt1HeaderLen+8+4:], 33) }},
		{"mask_larger_than_span", func(b []byte) {
			b[vzt1HeaderLen+2] = VZT1ColFlagHasNullMask | VZT1ColFlagEmpty
			binary.LittleEndian.PutUint32(b[vzt1HeaderLen+4:], 0)
		}},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			bad := append([]byte(nil), good...)
			tc.fn(bad)
			resignVZT1(bad)
			if _, err := DecodeVZT1ViewInto(bad, VZT1Limits{}, &view); !errors.Is(err, ErrVZT1BadDescriptor) {
				t.Fatalf("%s: got err=%v want ErrVZT1BadDescriptor", tc.name, err)
			}
		})
	}

	// 5. Decoder reuse after failure succeeds cleanly.
	if _, err := DecodeVZT1ViewInto(good, VZT1Limits{}, &view); err != nil {
		t.Fatalf("decoder reuse after failure: %v", err)
	}
	// 6. Zero-column frame with zero payload succeeds.
	emptyFrame, err := EncodeVZT1Into(nil, &VZT1ChunkSpec{RowCount: 0})
	if err != nil || len(emptyFrame) != 36 {
		t.Fatalf("zero-col frame: len=%d err=%v", len(emptyFrame), err)
	}
	if _, err := DecodeVZT1ViewInto(emptyFrame, VZT1Limits{}, &view); err != nil || view.ColCount != 0 {
		t.Fatalf("decode zero-col frame: err=%v colCount=%d", err, view.ColCount)
	}
}

func BenchmarkRichDirectory(b *testing.B) {
	for _, tc := range []struct {
		name string
		cols int
	}{
		{"C1", 1},
		{"C8", 8},
		{"C32", 32},
		{"C256", 256},
	} {
		b.Run(tc.name, func(b *testing.B) {
			const rows = 64
			raw := makeVZT1TestI64Bytes(make([]int64, rows))
			inputs := make([]VZT1ColumnInput, tc.cols)
			for i := range inputs {
				inputs[i] = VZT1ColumnInput{Encoding: VZT1EncRawI64, Data: raw}
			}
			spec := VZT1ChunkSpec{RowCount: rows, Cols: inputs}
			buf := make([]byte, 0, rows*8*tc.cols+4096)
			var err error
			buf, err = EncodeVZT1Into(buf[:0], &spec)
			if err != nil {
				b.Fatal(err)
			}
			var view VZT1FrameView
			view.Cols = make([]VZT1ColumnView, 0, tc.cols)
			b.ReportMetric(float64(len(buf)), "frame_B")
			b.ResetTimer()
			b.ReportAllocs()
			for b.Loop() {
				if _, err := DecodeVZT1ViewInto(buf, VZT1Limits{}, &view); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func FuzzVZT1CompactDir(f *testing.F) {
	f.Add(uint8(4), uint8(8), uint8(0x55), []byte("VZT1\x02\x00"))
	f.Add(uint8(0), uint8(0), uint8(0), []byte{})
	f.Add(uint8(16), uint8(1), uint8(0xff), []byte{0, 1, 2, 3, 4, 5, 6, 7})

	f.Fuzz(func(t *testing.T, rawCols uint8, rawRows uint8, flagSeed uint8, rawBytes []byte) {
		// 1. Arbitrary raw bytes must fail closed without panicking.
		var view VZT1FrameView
		_, _ = DecodeVZT1ViewInto(rawBytes, VZT1Limits{MaxFrameBytes: 1 << 20, MaxCols: 256, MaxRows: 4096}, &view)

		// 2. Structured round-trip across column mixes.
		ncols := int(rawCols % 17)
		rows := int(rawRows % 17)
		maskBytes := (rows + 7) / 8
		cols := make([]VZT1ColumnInput, ncols)
		for i := range ncols {
			mode := (int(flagSeed) + i*5) % 4
			switch mode {
			case 0:
				cols[i] = VZT1ColumnInput{Encoding: VZT1EncRawI64, Flags: VZT1ColFlagEmpty}
			case 1:
				cols[i] = VZT1ColumnInput{Encoding: VZT1EncRawBytes, Flags: VZT1ColFlagAllNull}
			case 2:
				data := make([]byte, rows*8)
				for j := range data {
					data[j] = byte(i*13 + j)
				}
				cols[i] = VZT1ColumnInput{Encoding: VZT1EncRawI64, Data: data}
			case 3:
				if rows == 0 {
					cols[i] = VZT1ColumnInput{Encoding: VZT1EncRawI64, Flags: VZT1ColFlagEmpty}
					continue
				}
				nm := make([]byte, maskBytes)
				nm[0] = 0x01
				data := make([]byte, rows*8)
				cols[i] = VZT1ColumnInput{Encoding: VZT1EncRawI64, Flags: VZT1ColFlagHasNullMask, NullMask: nm, Data: data}
			}
		}
		frame, err := EncodeVZT1Into(nil, &VZT1ChunkSpec{RowCount: uint32(rows), Cols: cols})
		if err != nil {
			t.Fatalf("EncodeVZT1Into(cols=%d rows=%d): %v", ncols, rows, err)
		}
		rest, err := DecodeVZT1ViewInto(frame, VZT1Limits{}, &view)
		if err != nil || len(rest) != 0 || int(view.ColCount) != ncols || int(view.RowCount) != rows {
			t.Fatalf("DecodeVZT1ViewInto: err=%v rest=%d cols=%d/%d rows=%d/%d", err, len(rest), view.ColCount, ncols, view.RowCount, rows)
		}
		for i, c := range cols {
			if c.Flags&VZT1ColFlagEmpty != 0 || c.Flags&VZT1ColFlagAllNull != 0 {
				if view.Cols[i].Data != nil {
					t.Fatalf("col %d expected nil Data", i)
				}
			} else if !bytes.Equal(view.Cols[i].Data, c.Data) {
				t.Fatalf("col %d data mismatch", i)
			}
		}
		// 3. Re-signed single-byte mutation must fail closed without panicking.
		if len(rawBytes) > 0 && len(frame) > vzt1HeaderLen+vzt1TrailerLen {
			mut := append([]byte(nil), frame...)
			idx := vzt1HeaderLen + int(rawBytes[0])%(len(frame)-vzt1HeaderLen-vzt1TrailerLen)
			mut[idx] ^= 0x01 | rawBytes[0]
			resignVZT1(mut)
			_, _ = DecodeVZT1ViewInto(mut, VZT1Limits{}, &view)
		}
	})
}
