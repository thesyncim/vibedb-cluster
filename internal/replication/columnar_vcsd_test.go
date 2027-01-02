package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func testVCSDSchemaDigest() Digest {
	var d Digest
	for i := range d {
		d[i] = byte(0xA0 + i)
	}
	return d
}

func makeTestVCSDBatch(rows int) ([][]byte, *columnbatch.Batch) {
	services := []string{"api-gateway", "auth-svc", "billing-core", "search-idx"}
	regions := []string{"us-east-1", "eu-west-1", "ap-south-1"}
	keys := make([][]byte, rows)
	b := &columnbatch.Batch{
		Rows: rows,
		Cols: []columnbatch.Column{
			{Name: "id", Type: columnbatch.TypeInt64, Rows: rows, I64: make([]int64, rows)},
			{Name: "ts", Type: columnbatch.TypeInt64, Rows: rows, I64: make([]int64, rows)},
			{Name: "price", Type: columnbatch.TypeDecimal, Scale: 2, Rows: rows, I64: make([]int64, rows), Nulls: make([]uint64, columnbatch.NullWords(rows))},
			{Name: "latency_ms", Type: columnbatch.TypeFloat64, Rows: rows, F64: make([]float64, rows)},
			{Name: "ok", Type: columnbatch.TypeBool, Rows: rows, Bools: make([]uint64, columnbatch.NullWords(rows))},
			{Name: "service", Type: columnbatch.TypeBytes, Rows: rows, Refs: make([]uint64, rows), Nulls: make([]uint64, columnbatch.NullWords(rows))},
			{Name: "region", Type: columnbatch.TypeBytes, Rows: rows, Refs: make([]uint64, rows)},
		},
	}
	for r := range rows {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(r+1))
		keys[r] = append([]byte(nil), k[:]...)
		b.Cols[0].I64[r] = int64(r + 1)
		b.Cols[1].I64[r] = 1700000000000 + int64(r)*1000
		if r%17 == 0 {
			b.Cols[2].SetNull(r)
		} else {
			b.Cols[2].I64[r] = int64(1000 + (r%250)*5)
		}
		b.Cols[3].F64[r] = 1.25 + float64(r%50)*0.5
		if r%5 != 0 {
			b.Cols[4].Bools[r>>6] |= 1 << (uint(r) & 63)
		}
		if r%13 == 0 {
			b.Cols[5].SetNull(r)
		} else {
			svc := services[r%len(services)]
			off := len(b.Cols[5].Arena)
			b.Cols[5].Arena = append(b.Cols[5].Arena, svc...)
			b.Cols[5].Refs[r] = columnbatch.PackRef(off, len(svc))
		}
		reg := regions[r%len(regions)]
		off := len(b.Cols[6].Arena)
		b.Cols[6].Arena = append(b.Cols[6].Arena, reg...)
		b.Cols[6].Refs[r] = columnbatch.PackRef(off, len(reg))
	}
	return keys, b
}

func makeTestVCSDWideBatch(rows int) ([][]byte, *columnbatch.WideBatch) {
	services := []string{"api-gateway", "auth-svc", "billing-core", "search-idx"}
	keys := make([][]byte, rows)
	nw := columnbatch.NullWords(rows)
	wb := &columnbatch.WideBatch{
		Rows: rows,
		Cols: []columnbatch.Column{
			{Name: "id", Type: columnbatch.TypeInt64, Rows: rows, I64: make([]int64, rows)},
			{Name: "ts", Type: columnbatch.TypeInt64, Rows: rows, I64: make([]int64, rows)},
			{Name: "status", Type: columnbatch.TypeInt64, Rows: rows, I64: make([]int64, rows)},
			{Name: "service", Type: columnbatch.TypeBytes, Rows: rows, Refs: make([]uint64, rows), Nulls: make([]uint64, nw)},
		},
	}
	for r := range rows {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(r+1))
		keys[r] = append([]byte(nil), k[:]...)
		wb.Cols[0].I64[r] = int64(r + 1)
		wb.Cols[1].I64[r] = 1700000000000 + int64(r)*250
		wb.Cols[2].I64[r] = 200 + int64(r%5)
		if r%23 == 0 {
			wb.Cols[3].SetNull(r)
		} else {
			svc := services[r%len(services)]
			off := len(wb.Cols[3].Arena)
			wb.Cols[3].Arena = append(wb.Cols[3].Arena, svc...)
			wb.Cols[3].Refs[r] = columnbatch.PackRef(off, len(svc))
		}
	}
	return keys, wb
}

func makeVCSDCommand(t testing.TB, payload []byte, auth CommandAuthorityClass) Command {
	t.Helper()
	cmd := testCommand()
	cmd.Kind = CommandColumnarVCSD
	cmd.AuthorityClass = auth
	cmd.Batches = nil
	cmd.ColumnarVCSD = payload
	rel, rows := columnarVCSDHeaderMeta(payload)
	keyLen := int(binary.LittleEndian.Uint32(payload[48:52]))
	keyEnd := ColumnarVCSDHeaderBytes + keyLen
	cmd.Fingerprint = ColumnarVCSDFingerprint(rel, testVCSDSchemaDigest(), payload[ColumnarVCSDHeaderBytes:keyEnd], payload[keyEnd:])
	_ = rows
	return cmd
}

func TestColumnarVCSDRoundTripStandardAndWide(t *testing.T) {
	var enc columnbatch.StripeEncoder
	schemaDigest := testVCSDSchemaDigest()

	for _, rows := range []int{1, 16, 128, 4096} {
		keys, batch := makeTestVCSDBatch(rows)
		payload, err := EncodeColumnarVCSDBatchInto(nil, 3, schemaDigest, keys, batch, &enc)
		if err != nil {
			t.Fatalf("encode rows=%d: %v", rows, err)
		}
		cmd := makeVCSDCommand(t, payload, CommandAuthorityData)
		wire, err := AppendCommand(nil, cmd)
		if err != nil {
			t.Fatalf("AppendCommand rows=%d: %v", rows, err)
		}
		wantSize, err := CommandSize(cmd)
		if err != nil || wantSize != len(wire) {
			t.Fatalf("CommandSize mismatch rows=%d: got %d want %d err=%v", rows, wantSize, len(wire), err)
		}
		view, err := OpenCommand(wire)
		if err != nil {
			t.Fatalf("OpenCommand rows=%d: %v", rows, err)
		}
		if view.Kind() != CommandColumnarVCSD || view.MutationCount() != rows || view.RelationCount() != 1 {
			t.Fatalf("view header mismatch rows=%d: kind=%d muts=%d rels=%d", rows, view.Kind(), view.MutationCount(), view.RelationCount())
		}
		// RelationBatches must be empty on VCSD commands.
		it := view.RelationBatches()
		if it.Next() {
			t.Fatalf("RelationBatches yielded a batch for CommandColumnarVCSD")
		}
		vcsd, err := view.OpenColumnarVCSD()
		if err != nil {
			t.Fatalf("OpenColumnarVCSD rows=%d: %v", rows, err)
		}
		if vcsd.Relation != 3 || vcsd.ColCount != uint16(len(batch.Cols)) || vcsd.RowCount != uint32(rows) || vcsd.Wide || vcsd.SchemaDigest != schemaDigest {
			t.Fatalf("vcsd metadata mismatch rows=%d: %+v", rows, vcsd)
		}
		first, ok := vcsd.FirstKey()
		if !ok || !bytes.Equal(first, keys[0]) {
			t.Fatalf("FirstKey mismatch rows=%d", rows)
		}
		last, ok := vcsd.AppendLastKey(nil)
		if !ok || !bytes.Equal(last, keys[rows-1]) {
			t.Fatalf("LastKey mismatch rows=%d", rows)
		}
		if !bytes.Equal(view.ColumnarVCSDBytes(), payload) {
			t.Fatalf("ColumnarVCSDBytes mismatch rows=%d", rows)
		}
		// Raw zero-reencode wrapper must produce byte-identical payload.
		rawWrapped, err := EncodeColumnarVCSDRawInto(nil, 3, schemaDigest, vcsd.ColCount, vcsd.RowCount, false, vcsd.KeyBlock, vcsd.Stripe)
		if err != nil || !bytes.Equal(rawWrapped, payload) {
			t.Fatalf("EncodeColumnarVCSDRawInto mismatch rows=%d: err=%v", rows, err)
		}
		// Determinism check: second encode produces exact identical bytes.
		payload2, err := EncodeColumnarVCSDBatchInto(nil, 3, schemaDigest, keys, batch, &enc)
		if err != nil || !bytes.Equal(payload2, payload) {
			t.Fatalf("non-deterministic encode rows=%d: err=%v", rows, err)
		}
	}

	// Wide batch (> 4096 rows).
	wKeys, wb := makeTestVCSDWideBatch(8192)
	wPayload, err := EncodeColumnarVCSDWideInto(nil, 2, schemaDigest, wKeys, wb, &enc)
	if err != nil {
		t.Fatalf("encode wide: %v", err)
	}
	wCmd := makeVCSDCommand(t, wPayload, CommandAuthorityMembershipStableData)
	wWire, err := AppendCommand(nil, wCmd)
	if err != nil {
		t.Fatalf("AppendCommand wide: %v", err)
	}
	wView, err := OpenCommand(wWire)
	if err != nil {
		t.Fatalf("OpenCommand wide: %v", err)
	}
	wVCSD, err := wView.OpenColumnarVCSD()
	if err != nil || !wVCSD.Wide || wVCSD.RowCount != 8192 || wVCSD.Relation != 2 {
		t.Fatalf("wide view mismatch: err=%v %+v", err, wVCSD)
	}
}

func TestColumnarVCSDFailClosedValidationAndCorruption(t *testing.T) {
	var enc columnbatch.StripeEncoder
	schemaDigest := testVCSDSchemaDigest()
	keys, batch := makeTestVCSDBatch(32)

	// Unsorted keys rejected.
	badKeys := append([][]byte(nil), keys...)
	badKeys[5], badKeys[6] = badKeys[6], badKeys[5]
	if _, err := EncodeColumnarVCSDBatchInto(nil, 1, schemaDigest, badKeys, batch, &enc); err == nil {
		t.Fatal("expected unsorted keys to fail")
	}
	// Duplicate keys rejected.
	dupKeys := append([][]byte(nil), keys...)
	dupKeys[6] = dupKeys[5]
	if _, err := EncodeColumnarVCSDBatchInto(nil, 1, schemaDigest, dupKeys, batch, &enc); err == nil {
		t.Fatal("expected duplicate keys to fail")
	}
	// Oversized key rejected.
	bigKeys := append([][]byte(nil), keys...)
	bigKeys[0] = bytes.Repeat([]byte{'x'}, columnbatch.MaxLeafKeyBytes+1)
	if _, err := EncodeColumnarVCSDBatchInto(nil, 1, schemaDigest, bigKeys, batch, &enc); err == nil {
		t.Fatal("expected oversized key to fail")
	}
	// Zero schema digest rejected.
	if _, err := EncodeColumnarVCSDBatchInto(nil, 1, Digest{}, keys, batch, &enc); err == nil {
		t.Fatal("expected zero schema digest to fail")
	}
	// Invalid relation ID rejected.
	if _, err := EncodeColumnarVCSDBatchInto(nil, 0, schemaDigest, keys, batch, &enc); err == nil {
		t.Fatal("expected relation 0 to fail")
	}
	if _, err := EncodeColumnarVCSDBatchInto(nil, MaxRelationID+1, schemaDigest, keys, batch, &enc); err == nil {
		t.Fatal("expected relation > MaxRelationID to fail")
	}

	payload, err := EncodeColumnarVCSDBatchInto(nil, 1, schemaDigest, keys, batch, &enc)
	if err != nil {
		t.Fatal(err)
	}

	// Non-data authority classes rejected fail-closed.
	for _, cls := range []CommandAuthorityClass{
		CommandAuthorityTopology,
		CommandAuthorityRequestLedger,
		CommandAuthorityExecutionSession,
	} {
		cmd := makeVCSDCommand(t, payload, cls)
		if _, err := AppendCommand(nil, cmd); err == nil {
			t.Fatalf("authority class %d unexpectedly accepted", cls)
		}
	}

	// Unrelated CommandMutationBatch carrying ColumnarVCSD rejected.
	badOther := testCommand()
	badOther.Kind = CommandMutationBatch
	badOther.ColumnarVCSD = payload
	if _, err := AppendCommand(nil, badOther); err == nil {
		t.Fatal("expected CommandMutationBatch carrying ColumnarVCSD to fail")
	}

	// CommandColumnarVCSD carrying Batches rejected.
	badBatch := makeVCSDCommand(t, payload, CommandAuthorityData)
	badBatch.Batches = []RelationMutationBatch{{Relation: 1, Mutations: []Mutation{{Kind: MutationPut, Key: []byte("k"), Value: []byte("v")}}}}
	if _, err := AppendCommand(nil, badBatch); err == nil {
		t.Fatal("expected CommandColumnarVCSD carrying Batches to fail")
	}

	// Alias overlap rejected.
	buf := make([]byte, 0, len(payload)+1024)
	buf = append(buf, payload...)
	aliasBuf := buf[:0]
	aliasCmd := makeVCSDCommand(t, buf, CommandAuthorityData)
	if _, err := AppendCommand(aliasBuf, aliasCmd); err == nil {
		t.Fatal("expected aliased append region to fail")
	}

	// Valid wire envelope for truncation / bit-flip tests.
	cmd := makeVCSDCommand(t, payload, CommandAuthorityData)
	wire, err := AppendCommand(nil, cmd)
	if err != nil {
		t.Fatal(err)
	}

	// Truncations fail closed.
	for _, cut := range []int{0, 10, commandHeaderBytes, commandHeaderBytes + 60, len(wire) / 2, len(wire) - 1} {
		if _, err := OpenCommand(wire[:cut]); err == nil {
			t.Fatalf("truncation at %d unexpectedly succeeded", cut)
		}
	}

	// Flipping bytes in VRCS header, key block, stripe, and outer trailer fails closed.
	keyLen := int(binary.LittleEndian.Uint32(payload[48:52]))
	vrcsStart := commandHeaderBytes + len(cmd.Tenant) + len(cmd.Distribution) + len(cmd.Shard)
	flipOffsets := []int{
		vrcsStart,                               // magic
		vrcsStart + 4,                           // version
		vrcsStart + 5,                           // flags
		vrcsStart + 14,                          // reserved
		vrcsStart + 60,                          // header CRC
		vrcsStart + ColumnarVCSDHeaderBytes + 4, // key block
		vrcsStart + ColumnarVCSDHeaderBytes + keyLen + 12, // stripe directory CRC
		len(wire) - envelopeChecksumBytes - 4,             // stripe payload byte
		len(wire) - 1,                                     // outer envelope trailer
	}
	for _, off := range flipOffsets {
		corrupt := append([]byte(nil), wire...)
		corrupt[off] ^= 0x5A
		if _, err := OpenCommand(corrupt); err == nil {
			t.Fatalf("bit-flip at offset %d unexpectedly succeeded", off)
		}
	}

	// Re-seal outer envelope after mutating VRCS header/body (simulating
	// Byzantine leader or pre-admission forgery): OpenCommand must still reject!
	forged := append([]byte(nil), wire...)
	forged[vrcsStart+ColumnarVCSDHeaderBytes+keyLen+len(payload)-ColumnarVCSDHeaderBytes-keyLen-1] ^= 0x01
	sealEnvelope(forged)
	if _, err := OpenCommand(forged); !errors.Is(err, ErrColumnarVCSDCorrupt) {
		t.Fatalf("forged stripe with valid outer CRC: got %v want ErrColumnarVCSDCorrupt", err)
	}

	// Trailing byte inside valid outer envelope rejected.
	trailing := make([]byte, len(payload)+1)
	copy(trailing, payload)
	if _, err := OpenColumnarVCSDPayload(trailing); !errors.Is(err, ErrColumnarVCSDCorrupt) {
		t.Fatalf("trailing VRCS byte: got %v want ErrColumnarVCSDCorrupt", err)
	}

	// Envelope header disagreeing with VRCS relation/rowCount (even with valid outer CRC).
	mismatch := append([]byte(nil), wire...)
	appendU32(mismatch, 24, 33)
	sealEnvelope(mismatch)
	if _, err := OpenCommand(mismatch); !errors.Is(err, ErrEnvelopeSemantic) {
		t.Fatalf("header rowCount mismatch: got %v want ErrEnvelopeSemantic", err)
	}
}

func TestColumnarVCSDOpenCommandZeroAlloc(t *testing.T) {
	var enc columnbatch.StripeEncoder
	keys, batch := makeTestVCSDBatch(256)
	payload, err := EncodeColumnarVCSDBatchInto(nil, 1, testVCSDSchemaDigest(), keys, batch, &enc)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := AppendCommand(nil, makeVCSDCommand(t, payload, CommandAuthorityData))
	if err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(200, func() {
		view, err := OpenCommand(wire)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := view.OpenColumnarVCSD(); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("OpenCommand+OpenColumnarVCSD allocs = %v, want 0", allocs)
	}
}

func TestColumnarVCSDWALSizeVsJSONRowCommand(t *testing.T) {
	const rows = 4096
	keys, batch := makeTestVCSDBatch(rows)
	var enc columnbatch.StripeEncoder
	vcsdPayload, err := EncodeColumnarVCSDBatchInto(nil, 1, testVCSDSchemaDigest(), keys, batch, &enc)
	if err != nil {
		t.Fatal(err)
	}
	vcsdWire, err := AppendCommand(nil, makeVCSDCommand(t, vcsdPayload, CommandAuthorityData))
	if err != nil {
		t.Fatal(err)
	}

	muts := make([]Mutation, rows)
	for r := range rows {
		svc := "null"
		if !batch.Cols[5].IsNull(r) {
			svc = fmt.Sprintf(`"%s"`, batch.Cols[5].Bytes(r))
		}
		price := "null"
		if !batch.Cols[2].IsNull(r) {
			price = fmt.Sprintf("%d", batch.Cols[2].I64[r])
		}
		doc := fmt.Sprintf(
			`{"id":%d,"ts":%d,"price":%s,"latency_ms":%.2f,"ok":%t,"service":%s,"region":"%s"}`,
			batch.Cols[0].I64[r], batch.Cols[1].I64[r], price, batch.Cols[3].F64[r],
			batch.Cols[4].Bools[r>>6]>>(uint(r)&63)&1 != 0, svc, batch.Cols[6].Bytes(r),
		)
		muts[r] = Mutation{Kind: MutationPut, Key: keys[r], Value: []byte(doc)}
	}
	jsonCmd := testCommand()
	jsonCmd.Kind = CommandMutationBatch
	jsonCmd.Batches = []RelationMutationBatch{{Relation: 1, Mutations: muts}}
	jsonWire, err := AppendCommand(nil, jsonCmd)
	if err != nil {
		t.Fatal(err)
	}

	var rmbEnc CompactBatchEncoder
	rmbWire, _, err := AppendCommandCompact(nil, jsonCmd, &rmbEnc)
	if err != nil {
		t.Fatal(err)
	}

	ratioJSON := float64(len(jsonWire)) / float64(len(vcsdWire))
	ratioRMB := float64(len(rmbWire)) / float64(len(vcsdWire))
	t.Logf("4096 rows WAL command bytes: JSON=%d (%.2f B/row), RMB1=%d (%.2f B/row), VCSD=%d (%.2f B/row) => %.2fx smaller than JSON, %.2fx smaller than RMB1",
		len(jsonWire), float64(len(jsonWire))/rows,
		len(rmbWire), float64(len(rmbWire))/rows,
		len(vcsdWire), float64(len(vcsdWire))/rows,
		ratioJSON, ratioRMB,
	)
	if ratioJSON < 5.0 {
		t.Fatalf("expected VCSD to be >= 5x smaller than JSON row command, got %.2fx", ratioJSON)
	}
}

func BenchmarkColumnarVCSDEncode4096(b *testing.B) {
	keys, batch := makeTestVCSDBatch(4096)
	var enc columnbatch.StripeEncoder
	schemaDigest := testVCSDSchemaDigest()
	var buf []byte
	b.ReportAllocs()
	for b.Loop() {
		var err error
		buf, err = EncodeColumnarVCSDBatchInto(buf[:0], 1, schemaDigest, keys, batch, &enc)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkColumnarVCSDOpenCommand4096(b *testing.B) {
	keys, batch := makeTestVCSDBatch(4096)
	var enc columnbatch.StripeEncoder
	payload, err := EncodeColumnarVCSDBatchInto(nil, 1, testVCSDSchemaDigest(), keys, batch, &enc)
	if err != nil {
		b.Fatal(err)
	}
	wire, err := AppendCommand(nil, makeVCSDCommand(b, payload, CommandAuthorityData))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(wire)))
	for b.Loop() {
		if _, err := OpenCommand(wire); err != nil {
			b.Fatal(err)
		}
	}
}
