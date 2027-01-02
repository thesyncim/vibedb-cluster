package replication

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/structuralfsst"
	"github.com/thesyncim/vibecodec/templatepage"
	"github.com/thesyncim/vibedb/pkg/hlc"
)

func vcrDirEncMode(t *testing.T, frame []byte, col int) uint8 {
	t.Helper()
	schemaOff := binary.LittleEndian.Uint32(frame[24:28])
	return frame[int(schemaOff)+col*vcrDirEntryLen+1]
}

func vcrDirPayloadRange(frame []byte, col int) (start, end int) {
	schemaOff := binary.LittleEndian.Uint32(frame[24:28])
	dataOff := binary.LittleEndian.Uint32(frame[32:36])
	e := frame[int(schemaOff)+col*vcrDirEntryLen:]
	relOff := binary.LittleEndian.Uint32(e[8:12])
	ln := binary.LittleEndian.Uint32(e[12:16])
	s := int(dataOff + relOff)
	return s, s + int(ln)
}

func vcrResign(b []byte) []byte {
	c := append([]byte(nil), b...)
	end := len(c) - vcrTrailerLen
	binary.LittleEndian.PutUint32(c[end:], crc32.Checksum(c[:end], vcrCRCTable))
	return c
}

func vcrReplaceColPayload(frame []byte, col int, newMode uint8, newPayload []byte) []byte {
	ncols := int(binary.LittleEndian.Uint16(frame[6:8]))
	schemaOff := int(binary.LittleEndian.Uint32(frame[24:28]))
	nullOff := int(binary.LittleEndian.Uint32(frame[28:32]))
	dataOff := int(binary.LittleEndian.Uint32(frame[32:36]))
	totalLen := int(binary.LittleEndian.Uint32(frame[36:40]))
	payloadEnd := totalLen - vcrTrailerLen

	var out []byte
	out = append(out, frame[:dataOff]...)
	newDataOffs := make([]uint32, ncols)
	newDataLens := make([]uint32, ncols)
	for c := range ncols {
		newDataOffs[c] = uint32(len(out) - dataOff)
		if c == col {
			out = append(out, newPayload...)
			newDataLens[c] = uint32(len(newPayload))
		} else {
			s, e := vcrDirPayloadRange(frame, c)
			out = append(out, frame[s:e]...)
			newDataLens[c] = uint32(e - s)
		}
	}
	_ = nullOff
	_ = payloadEnd
	for c := range ncols {
		e := out[schemaOff+c*vcrDirEntryLen:]
		if c == col {
			e[1] = newMode
		}
		binary.LittleEndian.PutUint32(e[8:12], newDataOffs[c])
		binary.LittleEndian.PutUint32(e[12:16], newDataLens[c])
	}
	newTotal := len(out) + vcrTrailerLen
	binary.LittleEndian.PutUint32(out[36:40], uint32(newTotal))
	out = binary.LittleEndian.AppendUint32(out, crc32.Checksum(out, vcrCRCTable))
	return out
}

func makeRandUUID(rng *rand.Rand, upper bool) []byte {
	var hi, lo = rng.Uint64(), rng.Uint64()
	// Set RFC-4122 version 4 & variant bits for realism.
	hi = (hi &^ (0xF << 12)) | (0x4 << 12)
	lo = (lo &^ (0x3 << 62)) | (0x2 << 62)
	if upper {
		return []byte(fmt.Sprintf("%08X-%04X-%04X-%04X-%012X",
			uint32(hi>>32), uint16(hi>>16), uint16(hi), uint16(lo>>48), lo&0xFFFFFFFFFFFF))
	}
	return []byte(fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		uint32(hi>>32), uint16(hi>>16), uint16(hi), uint16(lo>>48), lo&0xFFFFFFFFFFFF))
}

func makeURLRows(n int, rng *rand.Rand) [][]byte {
	methods := []string{"api", "cdn", "auth", "billing"}
	resources := []string{"orders", "invoices", "sessions", "webhooks"}
	rows := make([][]byte, n)
	for i := range n {
		rows[i] = []byte(fmt.Sprintf(
			"https://%s.example.com/v1/tenants/%d/%s/%d/items?limit=%d&offset=%d",
			methods[rng.IntN(len(methods))],
			100+rng.IntN(50),
			resources[rng.IntN(len(resources))],
			1_000_000+i,
			50,
			rng.IntN(200),
		))
	}
	return rows
}

func makeLogRows(n int, rng *rand.Rand) [][]byte {
	levels := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	services := []string{"gateway", "scheduler", "ingester", "compactor"}
	rows := make([][]byte, n)
	for i := range n {
		sec := i % 60
		min := (i / 60) % 60
		hr := (i / 3600) % 24
		rows[i] = []byte(fmt.Sprintf(
			"2026-03-14T%02d:%02d:%02dZ level=%s svc=%s worker=%d req_id=%d status=%d latency_ms=%d",
			hr, min, sec,
			levels[rng.IntN(len(levels))],
			services[rng.IntN(len(services))],
			rng.IntN(32),
			10_000_000+i,
			200+(rng.IntN(4)*100),
			1+rng.IntN(250),
		))
	}
	return rows
}

// makeFSSTPathRows generates diverse hierarchical paths/messages with too many
// distinct structural templates for VTP1 (>16 shapes), exercising FSST.
func makeFSSTPathRows(n int, rng *rand.Rand) [][]byte {
	envs := []string{"prod", "stage", "dev", "canary"}
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	teams := []string{"payments", "search", "catalog", "identity", "analytics", "shipping"}
	nouns := []string{"controller", "dispatcher", "serializer", "validator", "aggregator", "replicator"}
	exts := []string{".json", ".parquet", ".wal", ".idx", ".meta", ".log"}
	rows := make([][]byte, n)
	for i := range n {
		depth := 2 + (i % 5)
		var sb strings.Builder
		sb.WriteString("/var/lib/vibedb/")
		sb.WriteString(envs[rng.IntN(len(envs))])
		sb.WriteByte('/')
		sb.WriteString(regions[rng.IntN(len(regions))])
		sb.WriteByte('/')
		for d := range depth {
			if d&1 == 0 {
				sb.WriteString(teams[rng.IntN(len(teams))])
			} else {
				sb.WriteString(nouns[rng.IntN(len(nouns))])
			}
			sb.WriteByte('/')
		}
		sb.WriteString(nouns[rng.IntN(len(nouns))])
		switch i % 6 {
		case 0:
			fmt.Fprintf(&sb, "_shard_%s", regions[rng.IntN(len(regions))])
		case 1:
			fmt.Fprintf(&sb, "_%s_part%03d", teams[rng.IntN(len(teams))], i%997)
		case 2:
			fmt.Fprintf(&sb, "_backup_%06x", rng.Uint32()&0xFFFFFF)
		case 3:
			fmt.Fprintf(&sb, "-v%d-%s-%d", 1+rng.IntN(9), envs[rng.IntN(len(envs))], i%31)
		case 4:
			fmt.Fprintf(&sb, "/seg/%s/%04x", nouns[rng.IntN(len(nouns))], rng.Uint32()&0xFFFF)
		default:
			fmt.Fprintf(&sb, ".tmp.%d.%s", rng.IntN(9999), teams[rng.IntN(len(teams))])
		}
		sb.WriteString(exts[rng.IntN(len(exts))])
		rows[i] = []byte(sb.String())
	}
	return rows
}

func makeRawColBytes(rows [][]byte) int {
	total := (len(rows) + 1) * 4
	for _, r := range rows {
		total += len(r)
	}
	return total
}

func TestVCR1UUIDModesRoundTripAndCasePreservation(t *testing.T) {
	rng := rand.New(rand.NewPCG(101, 202))
	const n = 256
	schema := []VCRColumnSchema{{Kind: VCRColString}}
	var encSc, decSc VCRScratch
	var in, out VCRBatchView

	cases := []struct {
		name      string
		wantMode  uint8
		wantFlag  uint8
		build     func() ([][]byte, []bool)
		checkFlag bool
	}{
		{
			name:      "all_lower",
			wantMode:  vcrStrEncUUID,
			wantFlag:  vcrUUIDCaseAllLower,
			checkFlag: true,
			build: func() ([][]byte, []bool) {
				vals := make([][]byte, n)
				for i := range n {
					vals[i] = makeRandUUID(rng, false)
				}
				return vals, nil
			},
		},
		{
			name:      "all_upper",
			wantMode:  vcrStrEncUUID,
			wantFlag:  vcrUUIDCaseAllUpper,
			checkFlag: true,
			build: func() ([][]byte, []bool) {
				vals := make([][]byte, n)
				for i := range n {
					vals[i] = makeRandUUID(rng, true)
				}
				return vals, nil
			},
		},
		{
			name:      "mixed_rows_with_nulls_and_digits_only",
			wantMode:  vcrStrEncUUID,
			wantFlag:  vcrUUIDCaseMixedRows,
			checkFlag: true,
			build: func() ([][]byte, []bool) {
				vals := make([][]byte, n)
				nulls := make([]bool, n)
				for i := range n {
					switch {
					case i == 0 || i == n-1 || i%13 == 0:
						nulls[i] = true
					case i == 1:
						vals[i] = []byte("00000000-0000-0000-0000-000000000000")
					default:
						vals[i] = makeRandUUID(rng, i%2 == 0)
					}
				}
				return vals, nulls
			},
		},
		{
			name:      "digits_only_and_upper_uses_all_upper_flag",
			wantMode:  vcrStrEncUUID,
			wantFlag:  vcrUUIDCaseAllUpper,
			checkFlag: true,
			build: func() ([][]byte, []bool) {
				vals := make([][]byte, n)
				for i := range n {
					if i%10 == 0 {
						vals[i] = []byte(fmt.Sprintf("%08d-%04d-%04d-%04d-%012d",
							rng.IntN(100000000), rng.IntN(10000), rng.IntN(10000), rng.IntN(10000), rng.Int64N(1000000000000)))
					} else {
						vals[i] = makeRandUUID(rng, true)
					}
				}
				return vals, nil
			},
		},
		{
			name:      "digits_only_decimal_beats_uuid_and_uuid_candidate_uses_all_lower",
			wantMode:  vcrStrEncTemplate,
			checkFlag: false,
			build: func() ([][]byte, []bool) {
				vals := make([][]byte, n)
				for i := range n {
					vals[i] = []byte(fmt.Sprintf("%08d-%04d-%04d-%04d-%012d",
						rng.IntN(100000000), rng.IntN(10000), rng.IntN(10000), rng.IntN(10000), rng.Int64N(1000000000000)))
				}
				return vals, nil
			},
		},
		{
			name:     "declines_mixed_case_within_single_row",
			wantMode: vcrStrEncRaw, // must NOT be UUID
			build: func() ([][]byte, []bool) {
				vals := make([][]byte, 16)
				for i := range vals {
					u := makeRandUUID(rng, false)
					if i == 5 {
						// Flip one nibble to uppercase inside an otherwise lowercase UUID.
						vals[i] = []byte(fmt.Sprintf("550e8400-E29B-41d4-a716-%012x", i))
					} else {
						vals[i] = u
					}
				}
				return vals, nil
			},
		},
		{
			name:     "declines_invalid_uuid_char",
			wantMode: vcrStrEncRaw,
			build: func() ([][]byte, []bool) {
				vals := make([][]byte, 16)
				for i := range vals {
					vals[i] = makeRandUUID(rng, false)
				}
				vals[7] = []byte("550e8400-e29b-41d4-a716-44665544000g")
				return vals, nil
			},
		},
		{
			name:     "dict_beats_uuid_for_low_cardinality",
			wantMode: vcrStrEncDict,
			build: func() ([][]byte, []bool) {
				pool := [][]byte{
					makeRandUUID(rng, false),
					makeRandUUID(rng, false),
					makeRandUUID(rng, false),
				}
				vals := make([][]byte, n)
				for i := range n {
					vals[i] = pool[rng.IntN(len(pool))]
				}
				return vals, nil
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vals, nulls := tc.build()
			in.Reset(len(vals), schema)
			for r := range vals {
				in.Ops[r] = VCROpInsert
				in.PKs[r] = uint64(r)
				in.LSNs[r] = uint64(100 + r)
				if nulls != nil && nulls[r] {
					in.Columns[0].HasNulls = true
					in.Columns[0].SetNull(r, true)
					in.Columns[0].Strs[r] = nil
				} else {
					in.Columns[0].Strs[r] = vals[r]
				}
			}
			frame, err := EncodeVCR1Into(nil, &in, &encSc)
			if err != nil {
				t.Fatalf("EncodeVCR1Into: %v", err)
			}
			gotMode := vcrDirEncMode(t, frame, 0)
			if tc.name == "declines_mixed_case_within_single_row" || tc.name == "declines_invalid_uuid_char" {
				if gotMode == vcrStrEncUUID {
					t.Fatalf("expected non-UUID encoding, got vcrStrEncUUID")
				}
			} else if tc.name == "digits_only_decimal_beats_uuid_and_uuid_candidate_uses_all_lower" {
				// Direct check: encodeVCRUUIDCandidate must emit all-lower flag (0) with no bitmap.
				cand, ok := encodeVCRUUIDCandidate(nil, &in.Columns[0], len(vals), len(vals), makeRawColBytes(vals))
				if !ok || cand[0] != vcrUUIDCaseAllLower || len(cand) != 1+len(vals)*16 {
					t.Fatalf("digits-only uuid candidate ok=%v flag=%d len=%d", ok, cand[0], len(cand))
				}
				// And full encoder must pick Template because 32 decimal digits bit-pack smaller than 16 B/row.
				s, e := vcrDirPayloadRange(frame, 0)
				if gotMode != vcrStrEncTemplate || e-s >= len(cand) {
					t.Fatalf("expected template < %d B, got mode=%d len=%d", len(cand), gotMode, e-s)
				}
			} else if gotMode != tc.wantMode {
				t.Fatalf("encMode got=%d want=%d", gotMode, tc.wantMode)
			}
			if tc.checkFlag {
				s, e := vcrDirPayloadRange(frame, 0)
				if frame[s] != tc.wantFlag {
					t.Fatalf("uuid caseFlag got=%d want=%d", frame[s], tc.wantFlag)
				}
				nonNull := 0
				for r := range vals {
					if nulls == nil || !nulls[r] {
						nonNull++
					}
				}
				wantLen := 1 + nonNull*16
				if tc.wantFlag == vcrUUIDCaseMixedRows {
					wantLen += (nonNull + 7) >> 3
				}
				if e-s != wantLen {
					t.Fatalf("uuid payload len=%d want=%d (nonNull=%d flag=%d)", e-s, wantLen, nonNull, tc.wantFlag)
				}
			}
			if err := out.DecodeVCR1(frame, &decSc); err != nil {
				t.Fatalf("DecodeVCR1: %v", err)
			}
			assertVCRBatchEqual(t, &out, &in)
		})
	}
}

func TestVCR1TemplateAndFSSTSelectionAndMultiColumn(t *testing.T) {
	rng := rand.New(rand.NewPCG(777, 888))
	const n = 512

	urls := makeURLRows(n, rng)
	logs := makeLogRows(n, rng)
	paths := makeFSSTPathRows(n, rng)
	uuidsL := make([][]byte, n)
	uuidsM := make([][]byte, n)
	incomp := make([][]byte, n)
	dictPool := [][]byte{[]byte("alpha"), []byte("beta"), []byte("gamma"), []byte("delta")}
	for i := range n {
		uuidsL[i] = makeRandUUID(rng, false)
		uuidsM[i] = makeRandUUID(rng, i%3 == 0)
		b := make([]byte, 32)
		for j := range b {
			b[j] = byte(rng.Uint32())
		}
		incomp[i] = b
	}

	schema := []VCRColumnSchema{
		{Kind: VCRColString}, // 0: const
		{Kind: VCRColString}, // 1: rle
		{Kind: VCRColString}, // 2: dict
		{Kind: VCRColString}, // 3: uuid lower
		{Kind: VCRColString}, // 4: uuid mixed + nulls
		{Kind: VCRColString}, // 5: template URLs + nulls
		{Kind: VCRColString}, // 6: template logs
		{Kind: VCRColString}, // 7: fsst paths + nulls
		{Kind: VCRColString}, // 8: raw incompressible
		{Kind: VCRColString}, // 9: all null
	}
	var in, out VCRBatchView
	in.Reset(n, schema)
	for r := range n {
		in.Ops[r] = VCROp(r % 3)
		in.PKs[r] = uint64(5000 + r)
		in.LSNs[r] = uint64(9000 + r*2)
		in.Columns[0].Strs[r] = []byte("constant-value")
		in.Columns[1].Strs[r] = []byte(fmt.Sprintf("run-%d", r/128))
		in.Columns[2].Strs[r] = dictPool[rng.IntN(len(dictPool))]
		in.Columns[3].Strs[r] = uuidsL[r]
		if r%11 == 0 {
			in.Columns[4].HasNulls = true
			in.Columns[4].SetNull(r, true)
		} else {
			in.Columns[4].Strs[r] = uuidsM[r]
		}
		if r%17 == 0 {
			in.Columns[5].HasNulls = true
			in.Columns[5].SetNull(r, true)
		} else {
			in.Columns[5].Strs[r] = urls[r]
		}
		in.Columns[6].Strs[r] = logs[r]
		if r%19 == 0 {
			in.Columns[7].HasNulls = true
			in.Columns[7].SetNull(r, true)
		} else {
			in.Columns[7].Strs[r] = paths[r]
		}
		in.Columns[8].Strs[r] = incomp[r]
		in.Columns[9].HasNulls = true
		in.Columns[9].SetNull(r, true)
	}

	var encSc, decSc VCRScratch
	frame, err := EncodeVCR1Into(nil, &in, &encSc)
	if err != nil {
		t.Fatalf("EncodeVCR1Into: %v", err)
	}

	wantModes := []uint8{
		vcrStrEncConst,
		vcrStrEncRLE,
		vcrStrEncDict,
		vcrStrEncUUID,
		vcrStrEncUUID,
		vcrStrEncTemplate,
		vcrStrEncTemplate,
		vcrStrEncFSST,
		vcrStrEncRaw,
		vcrStrEncEmpty,
	}
	for c, want := range wantModes {
		got := vcrDirEncMode(t, frame, c)
		if got != want {
			t.Errorf("col %d encMode got=%d want=%d", c, got, want)
		}
	}

	// Verify strict size win vs raw for every advanced mode.
	for _, tc := range []struct {
		col  int
		name string
		rows [][]byte
	}{
		{3, "uuid_lower", uuidsL},
		{5, "urls", urls},
		{6, "logs", logs},
		{7, "paths_fsst", paths},
	} {
		s, e := vcrDirPayloadRange(frame, tc.col)
		rawSz := makeRawColBytes(tc.rows)
		if e-s >= rawSz {
			t.Errorf("%s payload %d >= raw %d", tc.name, e-s, rawSz)
		}
		t.Logf("%-12s mode=%d payload=%5d B (%.2f B/row) vs raw=%5d B (%.2f B/row) => %.2fx smaller",
			tc.name, vcrDirEncMode(t, frame, tc.col),
			e-s, float64(e-s)/n, rawSz, float64(rawSz)/n, float64(rawSz)/float64(e-s))
	}

	if err := out.DecodeVCR1(frame, &decSc); err != nil {
		t.Fatalf("DecodeVCR1: %v", err)
	}
	assertVCRBatchEqual(t, &out, &in)

	// Re-encode and re-decode with the same scratch to ensure no stale arena state.
	frame, err = EncodeVCR1Into(frame, &in, &encSc)
	if err != nil {
		t.Fatalf("second EncodeVCR1Into: %v", err)
	}
	if err := out.DecodeVCR1(frame, &decSc); err != nil {
		t.Fatalf("second DecodeVCR1: %v", err)
	}
	assertVCRBatchEqual(t, &out, &in)
}

func TestVCR1ExtFailClosedCorruption(t *testing.T) {
	rng := rand.New(rand.NewPCG(55, 66))
	const n = 64
	urls := makeURLRows(n, rng)
	paths := makeFSSTPathRows(n, rng)
	uuids := make([][]byte, n)
	for i := range n {
		uuids[i] = makeRandUUID(rng, i%2 == 0)
	}
	// Make n not a multiple of 8 for tail-bit checks.
	const oddN = 13
	schema := []VCRColumnSchema{{Kind: VCRColString}, {Kind: VCRColString}, {Kind: VCRColString}}
	var in, out VCRBatchView
	var encSc, decSc VCRScratch
	in.Reset(oddN, schema)
	for r := range oddN {
		in.Ops[r] = VCROpInsert
		in.PKs[r] = uint64(r)
		in.LSNs[r] = uint64(r)
		in.Columns[0].Strs[r] = uuids[r]
		in.Columns[1].Strs[r] = urls[r]
		in.Columns[2].Strs[r] = paths[r]
	}
	baseFrame, err := EncodeVCR1Into(nil, &in, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	if vcrDirEncMode(t, baseFrame, 0) != vcrStrEncUUID {
		t.Fatalf("expected UUID mode for col 0, got %d", vcrDirEncMode(t, baseFrame, 0))
	}

	// Build a standalone valid template frame & FSST frame with n=64.
	var tplSc templatepage.EncodeScratch
	tplPage, ok, err := templatepage.EncodeIfSmallerWithScratch(nil, urls, nil, makeRawColBytes(urls), &tplSc)
	if err != nil || !ok {
		t.Fatalf("templatepage encode: ok=%v err=%v", ok, err)
	}
	var fsstSc structuralfsst.Scratch
	fsstBytes, ok := structuralfsst.EncodeBoundedInto(nil, paths, makeRawColBytes(paths), &fsstSc)
	if !ok {
		t.Fatalf("structuralfsst encode failed")
	}

	// 1. UUID corruption cases (valid outer VCR1 CRC).
	uStart, uEnd := vcrDirPayloadRange(baseFrame, 0)
	uPayload := append([]byte(nil), baseFrame[uStart:uEnd]...)
	uuidBad := []struct {
		name    string
		payload []byte
	}{
		{"uuid_empty", nil},
		{"uuid_bad_flag_3", append([]byte{3}, uPayload[1:]...)},
		{"uuid_bad_flag_255", append([]byte{255}, uPayload[1:]...)},
		{"uuid_truncated", uPayload[:len(uPayload)-1]},
		{"uuid_trailing_byte", append(append([]byte(nil), uPayload...), 0)},
		{"uuid_dirty_tail_bit", func() []byte {
			p := append([]byte(nil), uPayload...)
			// oddN=13 -> mask is 2 bytes, bits 5..7 of byte 1 (p[2]) must be 0.
			p[2] |= 0x80
			return p
		}()},
	}
	for _, tc := range uuidBad {
		f := vcrReplaceColPayload(baseFrame, 0, vcrStrEncUUID, tc.payload)
		if err := out.DecodeVCR1(f, &decSc); err == nil || out.Rows != 0 {
			t.Fatalf("%s accepted (rows=%d err=%v)", tc.name, out.Rows, err)
		}
	}

	// 2. Template & FSST corruption cases on a 64-row frame.
	in64 := VCRBatchView{}
	in64.Reset(n, schema)
	for r := range n {
		in64.Ops[r] = VCROpInsert
		in64.PKs[r] = uint64(r)
		in64.LSNs[r] = uint64(r)
		in64.Columns[0].Strs[r] = uuids[r]
		in64.Columns[1].Strs[r] = urls[r]
		in64.Columns[2].Strs[r] = paths[r]
	}
	f64, err := EncodeVCR1Into(nil, &in64, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	if vcrDirEncMode(t, f64, 1) != vcrStrEncTemplate || vcrDirEncMode(t, f64, 2) != vcrStrEncFSST {
		t.Fatalf("unexpected modes: col1=%d col2=%d", vcrDirEncMode(t, f64, 1), vcrDirEncMode(t, f64, 2))
	}

	// Build a wrong-row-count template page (n-1 rows).
	tplWrongRows, ok, err := templatepage.EncodeIfSmallerWithScratch(nil, urls[:n-1], nil, makeRawColBytes(urls[:n-1]), &tplSc)
	if err != nil || !ok {
		t.Fatalf("templatepage n-1 encode failed")
	}
	// Build a template page with a NULL bit set inside VTP1 (must be rejected).
	tplWithNull, ok, err := templatepage.EncodeIfSmallerWithScratch(nil, urls, []uint64{1}, makeRawColBytes(urls), &tplSc)
	if err != nil || !ok {
		t.Fatalf("templatepage with null encode failed")
	}
	// Build a flipped byte inside valid template page.
	tplFlipped := append([]byte(nil), tplPage...)
	tplFlipped[len(tplFlipped)/2] ^= 0xFF

	for _, tc := range []struct {
		name    string
		col     int
		mode    uint8
		payload []byte
	}{
		{"tpl_empty", 1, vcrStrEncTemplate, nil},
		{"tpl_truncated", 1, vcrStrEncTemplate, tplPage[:len(tplPage)-1]},
		{"tpl_trailing", 1, vcrStrEncTemplate, append(append([]byte(nil), tplPage...), 0)},
		{"tpl_flipped", 1, vcrStrEncTemplate, tplFlipped},
		{"tpl_wrong_rows", 1, vcrStrEncTemplate, tplWrongRows},
		{"tpl_has_nulls", 1, vcrStrEncTemplate, tplWithNull},
		{"tpl_bogus_magic", 1, vcrStrEncTemplate, []byte("NOPE1234567890123456789012345678")},
		{"fsst_empty", 2, vcrStrEncFSST, nil},
		{"fsst_truncated", 2, vcrStrEncFSST, fsstBytes[:len(fsstBytes)-1]},
		{"fsst_trailing", 2, vcrStrEncFSST, append(append([]byte(nil), fsstBytes...), 0)},
		{"fsst_wrong_kind_raw", 2, vcrStrEncFSST, func() []byte {
			var raw []byte
			raw = structuralfsst.AppendHeader(raw, structuralfsst.StructuralRaw, n)
			raw = structuralfsst.EncodeOffsets(raw, paths)
			for _, p := range paths {
				raw = append(raw, p...)
			}
			return raw
		}()},
		{"fsst_wrong_rows", 2, vcrStrEncFSST, func() []byte {
			enc, ok := structuralfsst.EncodeBoundedInto(nil, paths[:n-1], makeRawColBytes(paths[:n-1]), &fsstSc)
			if !ok {
				t.Fatal("fsst n-1 failed")
			}
			return enc
		}()},
		{"fsst_bad_sym_len_zero", 2, vcrStrEncFSST, func() []byte {
			p := append([]byte(nil), fsstBytes...)
			p[structuralfsst.HeaderLen+1] = 0
			return p
		}()},
		{"fsst_bad_sym_len_nine", 2, vcrStrEncFSST, func() []byte {
			p := append([]byte(nil), fsstBytes...)
			p[structuralfsst.HeaderLen+1] = 9
			return p
		}()},
		{"fsst_truncated_escape", 2, vcrStrEncFSST, func() []byte {
			// Single row with 0 symbols and a dangling 0xFF escape byte.
			var p []byte
			p = structuralfsst.AppendHeader(p, structuralfsst.StructuralFSST, 1)
			p = append(p, 0) // 0 symbols
			p = structuralfsst.EncodeOffsetsFromLens(p, []int{1})
			p = append(p, structuralfsst.EscapeCode)
			return p
		}()},
		{"unknown_mode_8", 0, 8, []byte{1, 2, 3}},
		{"unknown_mode_255", 0, 255, []byte{1, 2, 3}},
	} {
		f := vcrReplaceColPayload(f64, tc.col, tc.mode, tc.payload)
		if err := out.DecodeVCR1(f, &decSc); err == nil || out.Rows != 0 {
			t.Fatalf("%s accepted (rows=%d err=%v)", tc.name, out.Rows, err)
		}
	}

	// 3. Every single truncation and every byte flip on f64 must fail closed.
	for cut := range len(f64) {
		if err := out.DecodeVCR1(f64[:cut], &decSc); err == nil || out.Rows != 0 {
			t.Fatalf("truncation cut=%d/%d accepted", cut, len(f64))
		}
	}
	corrupt := make([]byte, len(f64))
	for i := 0; i < len(f64); i += 17 {
		copy(corrupt, f64)
		corrupt[i] ^= 0x40
		if err := out.DecodeVCR1(corrupt, &decSc); err == nil || out.Rows != 0 {
			t.Fatalf("bit flip at byte %d accepted", i)
		}
	}
	// Also test flipping CRC trailer byte with re-sign check on reserved field.
	badRes := append([]byte(nil), f64...)
	badRes[41] = 7
	if err := out.DecodeVCR1(vcrResign(badRes), &decSc); err == nil || out.Rows != 0 {
		t.Fatalf("reserved byte flip accepted")
	}
}

func TestVCR1ExtNullBoundaryMatrix(t *testing.T) {
	rng := rand.New(rand.NewPCG(314, 159))
	schema := []VCRColumnSchema{{Kind: VCRColString}, {Kind: VCRColString}, {Kind: VCRColString}}
	var encSc, decSc VCRScratch
	var in, out VCRBatchView

	for _, n := range []int{1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 63, 64, 65, 255} {
		urls := makeURLRows(n, rng)
		paths := makeFSSTPathRows(n, rng)
		uuids := make([][]byte, n)
		for i := range n {
			uuids[i] = makeRandUUID(rng, i%3 == 0)
		}
		for _, pattern := range []string{"leading_null", "trailing_null", "alternating", "single_nonnull"} {
			in.Reset(n, schema)
			for r := range n {
				in.Ops[r] = VCROpInsert
				in.PKs[r] = uint64(r)
				in.LSNs[r] = uint64(r)
				isNull := false
				switch pattern {
				case "leading_null":
					isNull = r == 0 && n > 1
				case "trailing_null":
					isNull = r == n-1 && n > 1
				case "alternating":
					isNull = r%2 == 0 && n > 1
				case "single_nonnull":
					isNull = r != n/2
				}
				for c, src := range [][][]byte{uuids, urls, paths} {
					if isNull {
						in.Columns[c].HasNulls = true
						in.Columns[c].SetNull(r, true)
					} else {
						in.Columns[c].Strs[r] = src[r]
					}
				}
			}
			frame, err := EncodeVCR1Into(nil, &in, &encSc)
			if err != nil {
				t.Fatalf("n=%d pattern=%s EncodeVCR1Into: %v", n, pattern, err)
			}
			if err := out.DecodeVCR1(frame, &decSc); err != nil {
				t.Fatalf("n=%d pattern=%s DecodeVCR1: %v", n, pattern, err)
			}
			assertVCRBatchEqual(t, &out, &in)
		}
	}
}

func TestVCR1ExtCompactBatchEndToEnd(t *testing.T) {
	rng := rand.New(rand.NewPCG(2027, 42))
	const n = 256
	urls := makeURLRows(n, rng)
	logs := makeLogRows(n, rng)
	muts := make([]Mutation, n)
	for i := range n {
		id := makeRandUUID(rng, false)
		val := fmt.Sprintf(`{"id":"%s","url":"%s","msg":"%s"}`, id, urls[i], logs[i])
		muts[i] = Mutation{
			Kind:  MutationPut,
			Key:   []byte(fmt.Sprintf("ev_%08d", i)),
			Value: []byte(val),
		}
	}
	var enc CompactBatchEncoder
	wire, ok, err := enc.EncodeVCR1MutationsInto(nil, muts)
	if err != nil || !ok {
		t.Fatalf("EncodeVCR1MutationsInto: ok=%v err=%v", ok, err)
	}
	var cur CompactBatchCursor
	rest, err := cur.Open(wire)
	if err != nil || len(rest) != 0 {
		t.Fatalf("Open: err=%v rest=%d", err, len(rest))
	}
	var kBuf, vBuf []byte
	var tm hlc.StatementTimes
	for i := range n {
		k, key, val, _, _, _, ok, err := cur.NextRowInto(kBuf, vBuf, &tm)
		if err != nil || !ok {
			t.Fatalf("NextRowInto(%d): ok=%v err=%v", i, ok, err)
		}
		if k != muts[i].Kind || !bytes.Equal(key, muts[i].Key) || !bytes.Equal(val, muts[i].Value) {
			t.Fatalf("row %d mismatch", i)
		}
	}
	rawBytes := 0
	for _, m := range muts {
		rawBytes += len(m.Key) + len(m.Value)
	}
	t.Logf("CompactBatch VCR1 JSON (UUID+URL+Log): %d B (%.2f B/row) vs raw %d B (%.2f B/row) => %.2fx smaller",
		len(wire), float64(len(wire))/n, rawBytes, float64(rawBytes)/n, float64(rawBytes)/float64(len(wire)))
}

func TestVCR1ExtWarmZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(8080, 9090))
	const n = 1024
	uuidsL := make([][]byte, n)
	uuidsM := make([][]byte, n)
	for i := range n {
		uuidsL[i] = makeRandUUID(rng, false)
		uuidsM[i] = makeRandUUID(rng, i%2 == 0)
	}
	urls := makeURLRows(n, rng)
	logs := makeLogRows(n, rng)
	paths := makeFSSTPathRows(n, rng)

	cases := []struct {
		name     string
		wantMode uint8
		cols     [][][]byte
		nullMod  int
	}{
		{"uuid_lower", vcrStrEncUUID, [][][]byte{uuidsL}, 0},
		{"uuid_mixed", vcrStrEncUUID, [][][]byte{uuidsM}, 13},
		{"template_urls", vcrStrEncTemplate, [][][]byte{urls}, 0},
		{"template_logs", vcrStrEncTemplate, [][][]byte{logs}, 17},
		{"fsst_paths", vcrStrEncFSST, [][][]byte{paths}, 19},
		{"combined_uuid_tpl_fsst", vcrStrEncTemplate, [][][]byte{uuidsL, uuidsM, urls, logs, paths}, 11},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			schema := make([]VCRColumnSchema, len(tc.cols))
			for i := range schema {
				schema[i] = VCRColumnSchema{Kind: VCRColString}
			}
			var in, out VCRBatchView
			in.Reset(n, schema)
			rawTotal := 0
			for r := range n {
				in.Ops[r] = VCROpInsert
				in.PKs[r] = uint64(r)
				in.LSNs[r] = uint64(1000 + r)
				for c, col := range tc.cols {
					rawTotal += len(col[r])
					if tc.nullMod > 0 && r%tc.nullMod == 0 && c == len(tc.cols)-1 {
						in.Columns[c].HasNulls = true
						in.Columns[c].SetNull(r, true)
					} else {
						in.Columns[c].Strs[r] = col[r]
					}
				}
			}
			rawTotal += len(tc.cols) * (n + 1) * 4

			var encSc, decSc VCRScratch
			frame, err := EncodeVCR1Into(nil, &in, &encSc)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name != "combined_uuid_tpl_fsst" {
				if got := vcrDirEncMode(t, frame, 0); got != tc.wantMode {
					t.Fatalf("encMode got=%d want=%d", got, tc.wantMode)
				}
			}
			if err := out.DecodeVCR1(frame, &decSc); err != nil {
				t.Fatal(err)
			}
			assertVCRBatchEqual(t, &out, &in)

			// Warm one more pass to settle scratch buffers.
			frame, err = EncodeVCR1Into(frame, &in, &encSc)
			if err != nil {
				t.Fatal(err)
			}
			if err := out.DecodeVCR1(frame, &decSc); err != nil {
				t.Fatal(err)
			}

			encAllocs := testing.AllocsPerRun(50, func() {
				var err error
				frame, err = EncodeVCR1Into(frame, &in, &encSc)
				if err != nil {
					t.Fatal(err)
				}
			})
			if encAllocs != 0 {
				t.Fatalf("EncodeVCR1Into warm allocs=%v, want 0", encAllocs)
			}
			decAllocs := testing.AllocsPerRun(50, func() {
				if err := out.DecodeVCR1(frame, &decSc); err != nil {
					t.Fatal(err)
				}
			})
			if decAllocs != 0 {
				t.Fatalf("DecodeVCR1 warm allocs=%v, want 0", decAllocs)
			}
			t.Logf("%s (%d rows): frame=%d B (%.2f B/row) vs raw=%d B (%.2f B/row) => %.2fx smaller",
				tc.name, n, len(frame), float64(len(frame))/n, rawTotal, float64(rawTotal)/n, float64(rawTotal)/float64(len(frame)))
		})
	}
}

func FuzzVCR1StringStreamDecode(f *testing.F) {
	rng := rand.New(rand.NewPCG(123, 456))
	const n = 32
	schema := []VCRColumnSchema{{Kind: VCRColString}, {Kind: VCRColString}, {Kind: VCRColString}}
	var in VCRBatchView
	var sc VCRScratch
	in.Reset(n, schema)
	urls := makeURLRows(n, rng)
	paths := makeFSSTPathRows(n, rng)
	for r := range n {
		in.Ops[r] = VCROp(r % 3)
		in.PKs[r] = uint64(r)
		in.LSNs[r] = uint64(r * 2)
		in.Columns[0].Strs[r] = makeRandUUID(rng, r%2 == 0)
		in.Columns[1].Strs[r] = urls[r]
		in.Columns[2].Strs[r] = paths[r]
	}
	seed, err := EncodeVCR1Into(nil, &in, &sc)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte("VCR1"))

	var out VCRBatchView
	var decSc VCRScratch
	f.Fuzz(func(t *testing.T, data []byte) {
		if err := out.DecodeVCR1(data, &decSc); err != nil {
			if out.Rows != 0 {
				t.Fatalf("failed decode left Rows=%d", out.Rows)
			}
			return
		}
		// Valid frame must round-trip cleanly if re-encoded.
		re, err := EncodeVCR1Into(nil, &out, &sc)
		if err != nil {
			return
		}
		var out2 VCRBatchView
		if err := out2.DecodeVCR1(re, &decSc); err != nil {
			t.Fatalf("re-encoded valid frame failed decode: %v", err)
		}
		assertVCRBatchEqual(t, &out2, &out)
	})
}

func BenchmarkVCR1StringEncodings(b *testing.B) {
	const n = 4096
	rng := rand.New(rand.NewPCG(4242, 9999))
	uuidsLower := make([][]byte, n)
	uuidsUpper := make([][]byte, n)
	uuidsMixed := make([][]byte, n)
	for i := range n {
		uuidsLower[i] = makeRandUUID(rng, false)
		uuidsUpper[i] = makeRandUUID(rng, true)
		uuidsMixed[i] = makeRandUUID(rng, i%2 == 0)
	}
	datasets := []struct {
		name string
		rows [][]byte
	}{
		{"urls", makeURLRows(n, rng)},
		{"logs", makeLogRows(n, rng)},
		{"paths_fsst", makeFSSTPathRows(n, rng)},
		{"uuids_lower", uuidsLower},
		{"uuids_upper", uuidsUpper},
		{"uuids_mixed", uuidsMixed},
	}

	schema := []VCRColumnSchema{{Kind: VCRColString}}
	for _, ds := range datasets {
		rawBytes := makeRawColBytes(ds.rows)
		var in, out VCRBatchView
		in.Reset(n, schema)
		for r := range n {
			in.Ops[r] = VCROpInsert
			in.PKs[r] = uint64(r)
			in.LSNs[r] = uint64(r)
			in.Columns[0].Strs[r] = ds.rows[r]
		}
		var encSc, decSc VCRScratch
		frame, err := EncodeVCR1Into(nil, &in, &encSc)
		if err != nil {
			b.Fatal(err)
		}
		s, e := vcrDirPayloadRange(frame, 0)
		colBytes := e - s
		mode := frame[int(binary.LittleEndian.Uint32(frame[24:28]))+1]

		b.Run(ds.name+"_encode", func(b *testing.B) {
			b.SetBytes(int64(rawBytes))
			b.ReportAllocs()
			for b.Loop() {
				var err error
				frame, err = EncodeVCR1Into(frame, &in, &encSc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(mode), "mode")
			b.ReportMetric(float64(rawBytes)/n, "raw_B/row")
			b.ReportMetric(float64(colBytes)/n, "vcr_B/row")
			b.ReportMetric(float64(rawBytes)/float64(colBytes), "ratio_x")
		})
		b.Run(ds.name+"_decode", func(b *testing.B) {
			b.SetBytes(int64(rawBytes))
			b.ReportAllocs()
			for b.Loop() {
				if err := out.DecodeVCR1(frame, &decSc); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(colBytes)/n, "vcr_B/row")
		})
	}
}
