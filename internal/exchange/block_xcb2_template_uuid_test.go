package exchange

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/templatepage"
	"github.com/thesyncim/vibedb-cluster/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibekit/crc32c"
)

func makeRandomURLRows(tb testing.TB, n int, withNulls bool) colwire.Rows {
	tb.Helper()
	rng := rand.New(rand.NewSource(101))
	tenants := []string{"acme", "globex", "initech", "umbrella", "stark", "wayne"}
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	statuses := []string{"confirmed", "pending", "shipped", "cancelled", "retry"}
	rows := colwire.NewRows(2, n)
	for i := range n {
		var c query.Cell
		if withNulls && i%5 == 0 {
			c = query.NullCell()
		} else {
			u := fmt.Sprintf(`"https://api.example.com/v2/tenants/%s/orders/%08d/items?region=%s&status=%s"`,
				tenants[rng.Intn(len(tenants))],
				10000000+rng.Intn(89999999),
				regions[rng.Intn(len(regions))],
				statuses[rng.Intn(len(statuses))])
			c, _ = query.ParseJSONCell([]byte(u))
		}
		rows.AppendRow(query.Int64Cell(int64(i)), c)
	}
	return rows
}

func makeRandomLogRows(tb testing.TB, n int, withNulls bool) colwire.Rows {
	tb.Helper()
	rng := rand.New(rand.NewSource(202))
	levels := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	services := []string{"auth", "billing", "catalog", "gateway", "search", "worker"}
	methods := []string{"GET", "POST", "PUT", "DELETE"}
	paths := []string{"/v1/users", "/v1/orders", "/v1/search", "/v1/events", "/healthz"}
	codes := []int{200, 201, 204, 400, 404, 429, 500, 503}
	rows := colwire.NewRows(1, n)
	for i := range n {
		if withNulls && i%7 == 0 {
			rows.AppendRow(query.NullCell())
			continue
		}
		line := fmt.Sprintf(`"2026-06-%02dT%02d:%02d:%02dZ %s service=%s method=%s path=%s status=%d latency_ms=%d"`,
			1+rng.Intn(28), rng.Intn(24), rng.Intn(60), rng.Intn(60),
			levels[rng.Intn(len(levels))],
			services[rng.Intn(len(services))],
			methods[rng.Intn(len(methods))],
			paths[rng.Intn(len(paths))],
			codes[rng.Intn(len(codes))],
			1+rng.Intn(2500))
		c, _ := query.ParseJSONCell([]byte(line))
		rows.AppendRow(c)
	}
	return rows
}

func makeRandomUUIDRows(tb testing.TB, n int, caseMode uint8, nullEvery int) colwire.Rows {
	tb.Helper()
	rng := rand.New(rand.NewSource(303 + int64(caseMode)*31 + int64(nullEvery)))
	rows := colwire.NewRows(1, n)
	for i := range n {
		if nullEvery > 0 && i%nullEvery == 0 {
			rows.AppendRow(query.NullCell())
			continue
		}
		u := fmt.Sprintf("%08x-%04x-4%03x-8%03x-%012x",
			rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
		switch caseMode {
		case xcbUUIDFlagAllUpper:
			u = strings.ToUpper(u)
		case xcbUUIDFlagMixed:
			if i%2 == 1 {
				u = strings.ToUpper(u)
			}
		}
		c, _ := query.ParseJSONCell([]byte(`"` + u + `"`))
		rows.AppendRow(c)
	}
	return rows
}

func makeShuffleMixRows(tb testing.TB, n int) colwire.Rows {
	tb.Helper()
	urls := makeRandomURLRows(tb, n, true)
	logs := makeRandomLogRows(tb, n, true)
	uids := makeRandomUUIDRows(tb, n, xcbUUIDFlagMixed, 4)
	regions := []string{"us-east-1", "us-west-2", "eu-west-1", "ap-south-1"}
	rows := colwire.NewRows(6, n)
	for i := range n {
		r, _ := query.ParseJSONCell([]byte(`"` + regions[i%len(regions)] + `"`))
		rows.AppendRow(
			query.Int64Cell(int64(i+1)),
			urls.Column(1)[i],
			logs.Column(0)[i],
			uids.Column(0)[i],
			r,
			query.BoolCell(i%3 == 0),
		)
	}
	return rows
}

// encodeXCB2BaselineNoTemplateUUID encodes rows using only pre-existing XCB2
// column encodings (colwire Dict/Structural/TextLZ4/CSW1-UUID) for apples-to-apples
// bandwidth measurement of EncTemplate and EncUUID.
func encodeXCB2BaselineNoTemplateUUID(tb testing.TB, rows *colwire.Rows) []byte {
	tb.Helper()
	n := rows.Len()
	cols := rows.Columns()
	stages := make([]csb2ColStage, cols)
	for c := range cols {
		if !stages[c].appendAllCells(rows.Column(c)) {
			tb.Fatalf("col %d not XCB2-eligible", c)
		}
	}
	kinds := make([]uint8, cols)
	var specs []colwire.StreamColSpec
	var colData []colwire.StreamColData
	bm := bitmapBytes(n)
	var side []byte
	for c := range cols {
		st := &stages[c]
		k := st.kind
		if k == xcbColStructural || k == xcbColDict {
			k = pickStringColKindStaged(st)
		}
		if k != xcbColNull && st.hasNull {
			k |= xcbColHasNullBit
			side = append(side, st.nulls[:bm]...)
		}
		kinds[c] = k
		base := k & xcbColKindMask
		if base == xcbColBool {
			side = append(side, st.bools[:bm]...)
			continue
		}
		if base == xcbColNull {
			continue
		}
		if base == xcbColInt64 {
			specs = append(specs, colwire.StreamColSpec{Type: colwire.StreamColInt64})
			colData = append(colData, colwire.StreamColData{Ints: st.ints[:n]})
			continue
		}
		strs := make([][]byte, n)
		var start uint32
		for i, end := range st.ends[:n] {
			strs[i] = st.bytes[start:end:end]
			start = end
		}
		sp := colwire.StreamColSpec{Type: xcbColType(base)}
		if base == xcbColDict {
			sp.MaxDictEntries = colwire.DefaultStreamDictMaxEntries
		}
		specs = append(specs, sp)
		colData = append(colData, colwire.StreamColData{Strings: strs})
	}
	var raw []byte
	if len(specs) == 0 {
		raw = binary.LittleEndian.AppendUint32(raw, uint32(n))
	}
	raw = append(raw, side...)
	if len(specs) > 0 {
		enc := colwire.NewStreamBatchEncoder(specs)
		var err error
		raw, err = enc.EncodeBatchInto(raw, colData)
		if err != nil {
			tb.Fatal(err)
		}
	}
	var out []byte
	out = append(out, xcb2Magic...)
	out = append(out, xcb2Version, 0)
	out = binary.LittleEndian.AppendUint16(out, uint16(cols))
	out = append(out, kinds...)
	out = binary.LittleEndian.AppendUint32(out, crc32c.Checksum(out))
	bodyStart := len(out)
	out = append(out, raw...)
	if len(side) > 0 || len(specs) == 0 {
		out = binary.LittleEndian.AppendUint32(out, crc32c.Checksum(out[bodyStart:]))
	}
	return out
}

func assertEveryByteAndTruncRejected(t *testing.T, data []byte, rowCount, cols int) {
	t.Helper()
	var dec colwire.Decoder
	var out colwire.Rows
	for i := range data {
		bad := bytes.Clone(data)
		bad[i] ^= 0x01
		if err := ReadBlock(&dec, &out, &Batch{Rows: uint32(rowCount), Data: bad}, cols); err == nil {
			t.Fatalf("bit flip at byte %d/%d was accepted", i, len(data))
		}
	}
	for trunc := 1; trunc < len(data); trunc += max(1, len(data)/24) {
		if err := ReadBlock(&dec, &out, &Batch{Rows: uint32(rowCount), Data: data[:trunc]}, cols); err == nil {
			t.Fatalf("truncation at %d/%d was accepted", trunc, len(data))
		}
	}
}

// buildSyntheticXCB2 wraps a raw side section (with csbCols == 0) in a valid
// XCB2 envelope with valid header and body CRC32Cs so malformed inner payloads
// are tested directly against fail-closed validators.
func buildSyntheticXCB2(kinds []uint8, rowCount int, side []byte) []byte {
	var body []byte
	body = binary.LittleEndian.AppendUint32(body, uint32(rowCount))
	body = append(body, side...)

	var out []byte
	out = append(out, xcb2Magic...)
	out = append(out, xcb2Version, 0)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(kinds)))
	out = append(out, kinds...)
	out = binary.LittleEndian.AppendUint32(out, crc32c.Checksum(out))
	out = append(out, body...)
	out = binary.LittleEndian.AppendUint32(out, crc32c.Checksum(body))
	return out
}

func TestXCB2EncTemplateAndUUIDRoundTripAndGating(t *testing.T) {
	t.Run("urls_use_template_and_round_trip", func(t *testing.T) {
		rows := makeRandomURLRows(t, 512, false)
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		kinds, _, _, err := parseXCB2Header(data, rows.Columns())
		if err != nil {
			t.Fatal(err)
		}
		if kinds[1] != xcbColTemplate {
			t.Fatalf("expected URL column kind xcbColTemplate (%d), got %d", xcbColTemplate, kinds[1])
		}
		var bd BlockDecoder
		var got colwire.Rows
		if err := bd.Read(&got, &Batch{Rows: uint32(rows.Len()), Data: data}, rows.Columns()); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
	})

	t.Run("logs_with_nulls_use_template_no_double_null_bit", func(t *testing.T) {
		rows := makeRandomLogRows(t, 512, true)
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		kinds, _, _, err := parseXCB2Header(data, rows.Columns())
		if err != nil {
			t.Fatal(err)
		}
		if kinds[0] != xcbColTemplate {
			t.Fatalf("expected nullable log column kind xcbColTemplate (%d, no HasNullBit), got %#x", xcbColTemplate, kinds[0])
		}
		var bd BlockDecoder
		var got colwire.Rows
		if err := bd.Read(&got, &Batch{Rows: uint32(rows.Len()), Data: data}, rows.Columns()); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
	})

	t.Run("uuid_lower_upper_mixed_and_nullable", func(t *testing.T) {
		cases := []struct {
			name      string
			mode      uint8
			n         int
			nullEvery int
			wantKind  uint8
		}{
			{"lower_128", xcbUUIDFlagAllLower, 128, 0, xcbColUUID},
			{"upper_128", xcbUUIDFlagAllUpper, 128, 0, xcbColUUID},
			{"mixed_131", xcbUUIDFlagMixed, 131, 0, xcbColUUID},
			{"mixed_nullable_133", xcbUUIDFlagMixed, 133, 3, xcbColUUID | xcbColHasNullBit},
			{"lower_nullable_17", xcbUUIDFlagAllLower, 17, 2, xcbColUUID | xcbColHasNullBit},
			{"upper_nullable_9", xcbUUIDFlagAllUpper, 9, 4, xcbColUUID | xcbColHasNullBit},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rows := makeRandomUUIDRows(t, tc.n, tc.mode, tc.nullEvery)
				data, err := AppendBlock(nil, &rows, 1<<20)
				if err != nil {
					t.Fatal(err)
				}
				kinds, flags, body, err := parseXCB2Header(data, 1)
				if err != nil {
					t.Fatal(err)
				}
				if kinds[0] != tc.wantKind {
					t.Fatalf("got kind %#x want %#x", kinds[0], tc.wantKind)
				}
				if flags&xcb2FlagLZ4 == 0 {
					off := 4 // csbCols==0 rowCount prefix
					if tc.nullEvery > 0 {
						off += bitmapBytes(tc.n)
					}
					if body[off] != tc.mode {
						t.Fatalf("got UUID mode %d want %d", body[off], tc.mode)
					}
				}
				var bd BlockDecoder
				var got colwire.Rows
				if err := bd.Read(&got, &Batch{Rows: uint32(tc.n), Data: data}, 1); err != nil {
					t.Fatal(err)
				}
				assertRowsEqualExact(t, &got, &rows)
			})
		}
	})

	t.Run("uuid_digits_only_plus_upper_keeps_all_upper_mode", func(t *testing.T) {
		var rows colwire.Rows
		for i := range 32 {
			u := "00000000-0000-0000-0000-000000000000"
			if i%2 == 1 {
				u = fmt.Sprintf("550E8400-E29B-41D4-A716-%012X", i)
			}
			c, _ := query.ParseJSONCell([]byte(`"` + u + `"`))
			rows.AppendRow(c)
		}
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		kinds, flags, body, err := parseXCB2Header(data, 1)
		if err != nil {
			t.Fatal(err)
		}
		if kinds[0] != xcbColUUID {
			t.Fatalf("got kind %#x want xcbColUUID", kinds[0])
		}
		if flags&xcb2FlagLZ4 == 0 && body[4] != xcbUUIDFlagAllUpper {
			t.Fatalf("expected xcbUUIDFlagAllUpper (no unnecessary mask), got mode %d", body[4])
		}
		var bd BlockDecoder
		var got colwire.Rows
		if err := bd.Read(&got, &Batch{Rows: 32, Data: data}, 1); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
	})

	t.Run("uuid_intrarow_mixed_and_invalid_decline_encuuid", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			uuid string
		}{
			{"intrarow_mixed", `"550e8400-E29B-41d4-a716-446655440000"`},
			{"non_hex", `"550e8400-e29b-41d4-a716-44665544000g"`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var rows colwire.Rows
				for i := range 32 {
					s := tc.uuid
					if tc.name == "non_hex" && i%2 == 0 {
						s = fmt.Sprintf(`"550e8400-e29b-41d4-a716-%012x"`, i)
					} else if tc.name == "intrarow_mixed" {
						s = fmt.Sprintf(`"550e8400-E29B-41d4-a716-%012x"`, i)
					}
					c, _ := query.ParseJSONCell([]byte(s))
					rows.AppendRow(c)
				}
				data, err := AppendBlock(nil, &rows, 1<<20)
				if err != nil {
					t.Fatal(err)
				}
				kinds, _, _, err := parseXCB2Header(data, 1)
				if err != nil {
					t.Fatal(err)
				}
				if kinds[0]&xcbColKindMask == xcbColUUID {
					t.Fatalf("%s unexpectedly selected xcbColUUID", tc.name)
				}
				var bd BlockDecoder
				var got colwire.Rows
				if err := bd.Read(&got, &Batch{Rows: 32, Data: data}, 1); err != nil {
					t.Fatal(err)
				}
				assertRowsEqualExact(t, &got, &rows)
			})
		}
	})

	t.Run("low_cardinality_uuid_prefers_dict_over_encuuid", func(t *testing.T) {
		pool := []string{
			`"550e8400-e29b-41d4-a716-446655440000"`,
			`"6ba7b810-9dad-11d1-80b4-00c04fd430c8"`,
			`"6ba7b811-9dad-11d1-80b4-00c04fd430c8"`,
			`"f47ac10b-58cc-4372-a567-0e02b2c3d479"`,
		}
		var rows colwire.Rows
		for i := range 256 {
			c, _ := query.ParseJSONCell([]byte(pool[i%len(pool)]))
			rows.AppendRow(c)
		}
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		kinds, _, _, err := parseXCB2Header(data, 1)
		if err != nil {
			t.Fatal(err)
		}
		if kinds[0] != xcbColDict {
			t.Fatalf("expected low-card UUID column to stay xcbColDict, got %d", kinds[0])
		}
		var bd BlockDecoder
		var got colwire.Rows
		if err := bd.Read(&got, &Batch{Rows: 256, Data: data}, 1); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
	})

	t.Run("unstructured_free_text_declines_template", func(t *testing.T) {
		rng := rand.New(rand.NewSource(909))
		const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 "
		var rows colwire.Rows
		for range 128 {
			var sb strings.Builder
			ln := 20 + rng.Intn(40)
			for range ln {
				sb.WriteByte(alphabet[rng.Intn(len(alphabet))])
			}
			c, _ := query.ParseJSONCell([]byte(`"` + sb.String() + `"`))
			rows.AppendRow(c)
		}
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		kinds, _, _, err := parseXCB2Header(data, 1)
		if err != nil {
			t.Fatal(err)
		}
		if kinds[0]&xcbColKindMask == xcbColTemplate {
			t.Fatalf("unstructured free text unexpectedly selected xcbColTemplate")
		}
		var bd BlockDecoder
		var got colwire.Rows
		if err := bd.Read(&got, &Batch{Rows: 128, Data: data}, 1); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
	})

	t.Run("multiple_template_and_uuid_mix_side_only", func(t *testing.T) {
		urls := makeRandomURLRows(t, 256, true)
		logs := makeRandomLogRows(t, 256, true)
		uids := makeRandomUUIDRows(t, 256, xcbUUIDFlagMixed, 5)
		rows := colwire.NewRows(4, 256)
		for i := range 256 {
			rows.AppendRow(urls.Column(1)[i], logs.Column(0)[i], uids.Column(0)[i], query.BoolCell(i%2 == 0))
		}
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		kinds, _, _, err := parseXCB2Header(data, 4)
		if err != nil {
			t.Fatal(err)
		}
		if kinds[0] != xcbColTemplate || kinds[1] != xcbColTemplate || kinds[2] != (xcbColUUID|xcbColHasNullBit) || kinds[3] != xcbColBool {
			t.Fatalf("unexpected side-only kinds: %v", kinds)
		}
		var bd BlockDecoder
		var got colwire.Rows
		if err := bd.Read(&got, &Batch{Rows: 256, Data: data}, 4); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
		assertEveryByteAndTruncRejected(t, data, 256, 4)
	})

	t.Run("low_card_repeated_urls_strict_size_gate", func(t *testing.T) {
		pool := []string{
			`"https://api.example.com/v2/tenants/acme/orders/10000001/items?region=us-east-1&status=ok"`,
			`"https://api.example.com/v2/tenants/globex/orders/10000002/items?region=eu-west-1&status=pending"`,
			`"https://api.example.com/v2/tenants/initech/orders/10000003/items?region=us-west-2&status=shipped"`,
			`"https://api.example.com/v2/tenants/stark/orders/10000004/items?region=ap-south-1&status=retry"`,
		}
		var rows colwire.Rows
		for i := range 512 {
			c, _ := query.ParseJSONCell([]byte(pool[i%len(pool)]))
			rows.AppendRow(c)
		}
		base := encodeXCB2BaselineNoTemplateUUID(t, &rows)
		gotBytes, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if len(gotBytes) > len(base) {
			t.Fatalf("XCB2 regressed wire size: got %d > baseline %d", len(gotBytes), len(base))
		}
		var bd BlockDecoder
		var got colwire.Rows
		if err := bd.Read(&got, &Batch{Rows: 512, Data: gotBytes}, 1); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
	})
}

func TestXCB2TemplateAndUUIDCorruptionFailClosed(t *testing.T) {
	t.Run("every_byte_and_truncation", func(t *testing.T) {
		urls := makeRandomURLRows(t, 64, true)
		urlData, err := AppendBlock(nil, &urls, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		assertEveryByteAndTruncRejected(t, urlData, 64, 2)

		uids := makeRandomUUIDRows(t, 65, xcbUUIDFlagMixed, 3)
		uidData, err := AppendBlock(nil, &uids, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		assertEveryByteAndTruncRejected(t, uidData, 65, 1)
	})

	t.Run("malformed_synthetic_streams", func(t *testing.T) {
		var dec colwire.Decoder
		var out colwire.Rows

		// 1. xcbColHasNullBit forbidden on xcbColTemplate.
		badTplNullBit := buildSyntheticXCB2([]uint8{xcbColTemplate | xcbColHasNullBit}, 8, make([]byte, 32))
		if err := ReadBlock(&dec, &out, &Batch{Rows: 8, Data: badTplNullBit}, 1); err == nil {
			t.Fatal("accepted xcbColTemplate with xcbColHasNullBit")
		}

		// 2. Truncated/oversized template pageLen.
		var badLen []byte
		badLen = binary.LittleEndian.AppendUint32(badLen, 999)
		if err := ReadBlock(&dec, &out, &Batch{Rows: 8, Data: buildSyntheticXCB2([]uint8{xcbColTemplate}, 8, badLen)}, 1); err == nil {
			t.Fatal("accepted oversized template pageLen")
		}
		var tinyLen []byte
		tinyLen = binary.LittleEndian.AppendUint32(tinyLen, 4)
		tinyLen = append(tinyLen, 1, 2, 3, 4)
		if err := ReadBlock(&dec, &out, &Batch{Rows: 8, Data: buildSyntheticXCB2([]uint8{xcbColTemplate}, 8, tinyLen)}, 1); err == nil {
			t.Fatal("accepted tiny template pageLen")
		}

		// 3. Corrupted VTP1 payload wrapped in valid outer XCB2 CRCs.
		tplRows := make([][]byte, 16)
		for i := range tplRows {
			tplRows[i] = fmt.Appendf(nil, "https://example.com/item/%06d", i*7)
		}
		vtp, err := templatepage.Encode(tplRows, nil, templatepage.Options{})
		if err != nil {
			t.Fatal(err)
		}
		corruptVTP := bytes.Clone(vtp)
		corruptVTP[len(corruptVTP)-1] ^= 0x80
		var sideCorrupt []byte
		sideCorrupt = binary.LittleEndian.AppendUint32(sideCorrupt, uint32(len(corruptVTP)))
		sideCorrupt = append(sideCorrupt, corruptVTP...)
		if err := ReadBlock(&dec, &out, &Batch{Rows: 16, Data: buildSyntheticXCB2([]uint8{xcbColTemplate}, 16, sideCorrupt)}, 1); err == nil {
			t.Fatal("accepted VTP1 CRC mismatch inside valid XCB2 envelope")
		}

		// 4. Mismatched VTP1 row count.
		var sideWrongRows []byte
		sideWrongRows = binary.LittleEndian.AppendUint32(sideWrongRows, uint32(len(vtp)))
		sideWrongRows = append(sideWrongRows, vtp...)
		if err := ReadBlock(&dec, &out, &Batch{Rows: 15, Data: buildSyntheticXCB2([]uint8{xcbColTemplate}, 15, sideWrongRows)}, 1); err == nil {
			t.Fatal("accepted VTP1 with mismatched row count")
		}

		// 5. Trailing garbage byte after valid VTP1 page.
		sideTrailing := append(bytes.Clone(sideWrongRows), 0x00)
		if err := ReadBlock(&dec, &out, &Batch{Rows: 16, Data: buildSyntheticXCB2([]uint8{xcbColTemplate}, 16, sideTrailing)}, 1); err == nil {
			t.Fatal("accepted trailing garbage after VTP1 page")
		}

		// 6. Invalid UUID mode (3).
		badMode := append([]byte{3}, make([]byte, 2*16)...)
		if err := ReadBlock(&dec, &out, &Batch{Rows: 2, Data: buildSyntheticXCB2([]uint8{xcbColUUID}, 2, badMode)}, 1); err == nil {
			t.Fatal("accepted invalid UUID mode 3")
		}

		// 7. All-null column marked xcbColUUID (nonNull == 0).
		allNullUUID := []byte{0x03, xcbUUIDFlagAllLower} // 2 rows, both null
		if err := ReadBlock(&dec, &out, &Batch{Rows: 2, Data: buildSyntheticXCB2([]uint8{xcbColUUID | xcbColHasNullBit}, 2, allNullUUID)}, 1); err == nil {
			t.Fatal("accepted all-null xcbColUUID")
		}

		// 8. Non-zero unused tail bit in UUID mixed-case mask (2 non-null rows => bits 2..7 must be 0).
		badMaskTail := append([]byte{xcbUUIDFlagMixed, 0x81}, make([]byte, 2*16)...)
		if err := ReadBlock(&dec, &out, &Batch{Rows: 2, Data: buildSyntheticXCB2([]uint8{xcbColUUID}, 2, badMaskTail)}, 1); err == nil {
			t.Fatal("accepted non-zero unused tail bit in UUID case mask")
		}

		// 9. Non-zero unused tail bit in null bitmap (2 rows => bits 2..7 must be 0).
		badNullTail := append([]byte{0x80, xcbUUIDFlagAllLower}, make([]byte, 2*16)...)
		if err := ReadBlock(&dec, &out, &Batch{Rows: 2, Data: buildSyntheticXCB2([]uint8{xcbColUUID | xcbColHasNullBit}, 2, badNullTail)}, 1); err == nil {
			t.Fatal("accepted non-zero unused tail bit in UUID null bitmap")
		}

		// 10. Truncated UUID raw payload.
		shortUUID := append([]byte{xcbUUIDFlagAllLower}, make([]byte, 15)...)
		if err := ReadBlock(&dec, &out, &Batch{Rows: 2, Data: buildSyntheticXCB2([]uint8{xcbColUUID}, 2, shortUUID)}, 1); err == nil {
			t.Fatal("accepted truncated UUID raw bytes")
		}
	})

	t.Run("template_decoded_bound_rejects_huge_literal", func(t *testing.T) {
		// 1 template, 1 literal of 2000 bytes, 10000 rows => ~20 MiB > maxDecodedBlock (16 MiB).
		bigLit := bytes.Repeat([]byte("a"), 2000)
		tplRows := make([][]byte, 10000)
		for i := range tplRows {
			tplRows[i] = fmt.Appendf(nil, "%s/%06d", bigLit, i)
		}
		vtp, err := templatepage.Encode(tplRows, nil, templatepage.Options{})
		if err != nil {
			t.Fatal(err)
		}
		var side []byte
		side = binary.LittleEndian.AppendUint32(side, uint32(len(vtp)))
		side = append(side, vtp...)
		var dec colwire.Decoder
		var out colwire.Rows
		if err := ReadBlock(&dec, &out, &Batch{Rows: 10000, Data: buildSyntheticXCB2([]uint8{xcbColTemplate}, 10000, side)}, 1); err == nil {
			t.Fatal("accepted VTP1 page exceeding maxDecodedBlock")
		}
	})
}

func TestXCB2TemplateAndUUIDWarmZeroAllocs(t *testing.T) {
	cases := []struct {
		name string
		rows colwire.Rows
	}{
		{"urls_256", makeRandomURLRows(t, 256, false)},
		{"urls_nulls_256", makeRandomURLRows(t, 256, true)},
		{"logs_nulls_256", makeRandomLogRows(t, 256, true)},
		{"uuids_mixed_nulls_256", makeRandomUUIDRows(t, 256, xcbUUIDFlagMixed, 4)},
		{"shuffle_mix_256", makeShuffleMixRows(t, 256)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var enc csb2EncState
			dst := make([]byte, 0, 128<<10)
			var ok bool
			encFn := func() {
				dst, ok = enc.tryEncodeRows(dst[:0], &tc.rows)
				if !ok || !isXCB2(dst) {
					panic("tryEncodeRows failed")
				}
			}
			for range 20 {
				encFn()
			}
			if allocs := testing.AllocsPerRun(50, encFn); allocs != 0 {
				t.Fatalf("%s encode warm allocs = %.2f, want 0", tc.name, allocs)
			}

			var dec csb2DecState
			var arena []byte
			var out colwire.Rows
			batch := Batch{Rows: uint32(tc.rows.Len()), Data: bytes.Clone(dst)}
			decFn := func() {
				if err := readXCB2WithState(&dec, &out, &batch, tc.rows.Columns(), &arena); err != nil {
					panic(err)
				}
			}
			for range 20 {
				decFn()
			}
			if allocs := testing.AllocsPerRun(50, decFn); allocs != 0 {
				t.Fatalf("%s decode warm allocs = %.2f, want 0", tc.name, allocs)
			}
			assertRowsEqualExact(t, &out, &tc.rows)
		})
	}
}

func TestXCB2TemplateAndUUIDBandwidth(t *testing.T) {
	cases := []struct {
		name string
		rows colwire.Rows
	}{
		{"rand_urls_1024", makeRandomURLRows(t, 1024, false)},
		{"rand_urls_null_1024", makeRandomURLRows(t, 1024, true)},
		{"rand_logs_1024", makeRandomLogRows(t, 1024, false)},
		{"rand_logs_null_1024", makeRandomLogRows(t, 1024, true)},
		{"uuids_lower_1024", makeRandomUUIDRows(t, 1024, xcbUUIDFlagAllLower, 0)},
		{"uuids_upper_1024", makeRandomUUIDRows(t, 1024, xcbUUIDFlagAllUpper, 0)},
		{"uuids_mixed_1024", makeRandomUUIDRows(t, 1024, xcbUUIDFlagMixed, 0)},
		{"uuids_null50_1024", makeRandomUUIDRows(t, 1024, xcbUUIDFlagMixed, 2)},
		{"shuffle_mix_1024", makeShuffleMixRows(t, 1024)},
		{"bench_input_1024", benchmarkInput(t)},
	}
	for _, tc := range cases {
		legacy, err := appendLegacyBlock(nil, &tc.rows, 4<<20)
		if err != nil {
			t.Fatal(err)
		}
		base := encodeXCB2BaselineNoTemplateUUID(t, &tc.rows)
		xcb2, err := AppendBlock(nil, &tc.rows, 4<<20)
		if err != nil {
			t.Fatal(err)
		}
		if len(xcb2) > len(base) {
			t.Fatalf("%s: new XCB2 (%d B) exceeded baseline XCB2 (%d B)", tc.name, len(xcb2), len(base))
		}
		kinds, _, _, err := parseXCB2Header(xcb2, tc.rows.Columns())
		if err != nil {
			t.Fatal(err)
		}
		var bd BlockDecoder
		var got colwire.Rows
		if err := bd.Read(&got, &Batch{Rows: uint32(tc.rows.Len()), Data: xcb2}, tc.rows.Columns()); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &tc.rows)

		deltaPct := 100.0 * float64(len(xcb2)-len(base)) / float64(len(base))
		t.Logf("%-20s kinds=%v legacy=%6d B  base_xcb2=%6d B  new_xcb2=%6d B (%+5.1f%% vs base, %.2fx vs legacy)",
			tc.name, kinds, len(legacy), len(base), len(xcb2), deltaPct, float64(len(legacy))/float64(len(xcb2)))
	}
}

func BenchmarkXCB2TemplateAndUUIDShuffle(b *testing.B) {
	cases := []struct {
		name string
		rows colwire.Rows
	}{
		{"rand_urls_1024", makeRandomURLRows(b, 1024, false)},
		{"rand_logs_1024", makeRandomLogRows(b, 1024, false)},
		{"uuids_mixed_1024", makeRandomUUIDRows(b, 1024, xcbUUIDFlagMixed, 0)},
		{"uuids_null50_1024", makeRandomUUIDRows(b, 1024, xcbUUIDFlagMixed, 2)},
		{"shuffle_mix_1024", makeShuffleMixRows(b, 1024)},
	}
	for _, tc := range cases {
		var enc csb2EncState
		dst := make([]byte, 0, 256<<10)
		var ok bool
		b.Run(tc.name+"/encode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				dst, ok = enc.tryEncodeRows(dst[:0], &tc.rows)
				if !ok {
					b.Fatal("tryEncodeRows failed")
				}
			}
			b.ReportMetric(float64(len(dst))/float64(tc.rows.Len()), "wireB/row")
		})
		data := bytes.Clone(dst)
		batch := Batch{Rows: uint32(tc.rows.Len()), Data: data}
		var dec csb2DecState
		var arena []byte
		var out colwire.Rows
		b.Run(tc.name+"/decode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := readXCB2WithState(&dec, &out, &batch, tc.rows.Columns(), &arena); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
