package seglog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"os"
	"sync"
	"testing"

	"github.com/pierrec/lz4/v4"
	pb "go.etcd.io/raft/v3/raftpb"
)

func makeCompressiblePayload(size int) []byte {
	pattern := []byte(`{"op":"INSERT","table":"orders","region":"us-east-1","status":"confirmed","payload":"0123456789abcdef"}`)
	out := make([]byte, size)
	for i := 0; i < size; {
		i += copy(out[i:], pattern)
	}
	return out
}

func makeIncompressiblePayload(size int, seed uint64) []byte {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	out := make([]byte, size)
	for i := 0; i+8 <= len(out); i += 8 {
		binary.LittleEndian.PutUint64(out[i:i+8], rng.Uint64())
	}
	if rem := len(out) % 8; rem != 0 {
		var tail [8]byte
		binary.LittleEndian.PutUint64(tail[:], rng.Uint64())
		copy(out[len(out)-rem:], tail[:rem])
	}
	return out
}

func readActiveFrameHeaderAt(t *testing.T, e *Engine, off int64) (kind uint16, total uint64, compressed bool) {
	t.Helper()
	var hdr [recordHeaderBytes]byte
	if _, err := e.log.active.ReadAt(hdr[:], off); err != nil {
		t.Fatalf("ReadAt(%d): %v", off, err)
	}
	kind = binary.LittleEndian.Uint16(hdr[4:6])
	var err error
	total, compressed, err = inspectWaveHeader(hdr[:])
	if err != nil {
		t.Fatalf("inspectWaveHeader(%d): %v", off, err)
	}
	return kind, total, compressed
}

func TestWaveLZ4ThresholdAndSelection(t *testing.T) {
	e := newReservedEngine(t, 1)
	e.SetDataSyncForTesting(func(*os.File) error { return nil })

	// 1. Below 1024-byte threshold: must remain uncompressed RecordWave.
	small := makeCompressiblePayload(512)
	off := int64(e.log.activeOffset)
	if err := e.PersistWave(Wave{ID: waveID(1), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 1, Data: small}}}}}); err != nil {
		t.Fatal(err)
	}
	kind, total, compressed := readActiveFrameHeaderAt(t, e, off)
	if kind != RecordWave || compressed {
		t.Fatalf("small wave: kind=%d compressed=%v want RecordWave/false", kind, compressed)
	}
	state, _ := e.Group(1)
	if state.Entries[0].FrameOffset != 0 {
		t.Fatalf("small wave FrameOffset=%d want 0", state.Entries[0].FrameOffset)
	}
	off += int64(total)

	// 2. >= 1024 bytes and compressible: must use RecordWaveLZ4 and strictly shrink.
	large := makeCompressiblePayload(4096)
	rawFrame, _, _, err := e.prepareWave(Wave{ID: waveID(2), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 2, Term: 1, Data: large}}}}}, false)
	if err != nil {
		t.Fatal(err)
	}
	uncompressedLen := uint64(len(rawFrame))
	if err := e.PersistWave(Wave{ID: waveID(2), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 2, Term: 1, Data: large}}}}}); err != nil {
		t.Fatal(err)
	}
	kind, total, compressed = readActiveFrameHeaderAt(t, e, off)
	if kind != RecordWaveLZ4 || !compressed {
		t.Fatalf("compressible wave: kind=%d compressed=%v want RecordWaveLZ4/true", kind, compressed)
	}
	if total >= uncompressedLen {
		t.Fatalf("compressible wave did not shrink: compressed=%d uncompressed=%d", total, uncompressedLen)
	}
	state, _ = e.Group(1)
	if state.Entries[1].FrameOffset != uint64(off) || state.Entries[1].Bytes != uint64(len(large)) {
		t.Fatalf("compressed entry loc=%+v want FrameOffset=%d Bytes=%d", state.Entries[1], off, len(large))
	}
	off += int64(total)

	// Exact retry of compressed wave must be an idempotent no-op.
	if err := e.PersistWave(Wave{ID: waveID(2), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 2, Term: 1, Data: large}}}}}); err != nil {
		t.Fatalf("retry compressed wave: %v", err)
	}
	if uint64(e.log.activeOffset) != uint64(off) {
		t.Fatalf("retry appended bytes: offset=%d want=%d", e.log.activeOffset, off)
	}

	// 3. >= 1024 bytes but incompressible: must stay RecordWave.
	randPayload := makeIncompressiblePayload(4096, 42)
	if err := e.PersistWave(Wave{ID: waveID(3), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 3, Term: 1, Data: randPayload}}}}}); err != nil {
		t.Fatal(err)
	}
	kind, _, compressed = readActiveFrameHeaderAt(t, e, off)
	if kind != RecordWave || compressed {
		t.Fatalf("incompressible wave: kind=%d compressed=%v want RecordWave/false", kind, compressed)
	}
	state, _ = e.Group(1)
	if state.Entries[2].FrameOffset != 0 {
		t.Fatalf("incompressible wave FrameOffset=%d want 0", state.Entries[2].FrameOffset)
	}
	if err := e.DeepVerify(); err != nil {
		t.Fatalf("DeepVerify: %v", err)
	}

	// 4. Reusing a live compressed WaveID with modified payload must return ErrWaveConflict.
	e2 := newReservedEngine(t, 1)
	e2.SetDataSyncForTesting(func(*os.File) error { return nil })
	if err := e2.PersistWave(Wave{ID: waveID(9), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 1, Data: large}}}}}); err != nil {
		t.Fatal(err)
	}
	bad := bytes.Clone(large)
	bad[0] ^= 0xff
	if err := e2.PersistWave(Wave{ID: waveID(9), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 1, Data: bad}}}}}); !errors.Is(err, ErrWaveConflict) {
		t.Fatalf("conflicting compressed retry err=%v want ErrWaveConflict", err)
	}
}

func TestWaveLZ4RoundTripActiveSealedAndReopen(t *testing.T) {
	dir := t.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Reserve(64<<10, 1024, 64); err != nil {
		t.Fatal(err)
	}
	for g := uint64(1); g <= 4; g++ {
		if err := e.ReserveGroup(g, 128); err != nil {
			t.Fatal(err)
		}
	}

	type wantEntry struct {
		group uint64
		index uint64
		term  uint64
		data  []byte
	}
	var wants []wantEntry

	// Group 1: single compressed inline entry (tests runInlineLZ4 in sealed index).
	g1Data := makeCompressiblePayload(3072)
	if err := e.PersistWave(Wave{ID: waveID(1), Batches: []ReadyBatch{{
		GroupID: 1,
		Entries: []Entry{{Index: 1, Term: 1, Data: g1Data}},
	}}}); err != nil {
		t.Fatal(err)
	}
	wants = append(wants, wantEntry{1, 1, 1, g1Data})

	// Group 2: mixed uncompressed + multi-entry compressed wave + uncompressed + compressed wave.
	g2e1 := []byte("tiny")
	g2e2 := makeCompressiblePayload(2048)
	g2e3 := makeCompressiblePayload(2500)
	g2e4 := makeIncompressiblePayload(1500, 7)
	g2e5 := makeCompressiblePayload(1800)
	if err := e.PersistWave(Wave{ID: waveID(2), Batches: []ReadyBatch{{
		GroupID: 2,
		Entries: []Entry{{Index: 1, Term: 1, Data: g2e1}},
	}}}); err != nil {
		t.Fatal(err)
	}
	if err := e.PersistWave(Wave{ID: waveID(3), Batches: []ReadyBatch{{
		GroupID: 2,
		Entries: []Entry{
			{Index: 2, Term: 1, Data: g2e2},
			{Index: 3, Term: 2, Type: pb.EntryConfChangeV2, Data: g2e3},
		},
	}}}); err != nil {
		t.Fatal(err)
	}
	if err := e.PersistWave(Wave{ID: waveID(4), Batches: []ReadyBatch{{
		GroupID: 2,
		Entries: []Entry{{Index: 4, Term: 2, Data: g2e4}},
	}}}); err != nil {
		t.Fatal(err)
	}
	if err := e.PersistWave(Wave{ID: waveID(5), Batches: []ReadyBatch{{
		GroupID: 2,
		Entries: []Entry{{Index: 5, Term: 3, Data: g2e5}},
	}}}); err != nil {
		t.Fatal(err)
	}
	wants = append(wants,
		wantEntry{2, 1, 1, g2e1},
		wantEntry{2, 2, 1, g2e2},
		wantEntry{2, 3, 2, g2e3},
		wantEntry{2, 4, 2, g2e4},
		wantEntry{2, 5, 3, g2e5},
	)

	// Group 3: compressible shared blob extent (two entries sharing one extent in RecordWaveLZ4).
	blob := makeCompressiblePayload(2048 + 16)
	digest := [16]byte{9, 8, 7}
	if err := e.PersistWave(Wave{ID: waveID(6), Blob: blob, Batches: []ReadyBatch{{
		GroupID:         3,
		NodeIncarnation: 1,
		ReadyID:         1,
		ReadyDigest:     digest,
		Entries: []Entry{
			{Index: 1, Term: 1, ExtentID: 1, ExtentBytes: uint64(len(blob)), DataOffset: 0, DataBytes: 1024},
			{Index: 2, Term: 1, Type: pb.EntryConfChange, ExtentID: 1, ExtentBytes: uint64(len(blob)), DataOffset: 1024, DataBytes: 1024},
		},
	}}}); err != nil {
		t.Fatal(err)
	}
	wants = append(wants, wantEntry{3, 1, 1, blob}, wantEntry{3, 2, 1, blob})

	// Group 4: multi-group wave with Group 2 sharing one compressed frame.
	g2e6 := makeCompressiblePayload(1400)
	g4e1 := makeCompressiblePayload(1600)
	if err := e.PersistWave(Wave{ID: waveID(7), Batches: []ReadyBatch{
		{GroupID: 2, Entries: []Entry{{Index: 6, Term: 3, Data: g2e6}}},
		{GroupID: 4, Entries: []Entry{{Index: 1, Term: 1, Data: g4e1}}},
	}}); err != nil {
		t.Fatal(err)
	}
	wants = append(wants, wantEntry{2, 6, 3, g2e6}, wantEntry{4, 1, 1, g4e1})

	verifyAll := func(stage string, eng *Engine) {
		t.Helper()
		if err := eng.DeepVerify(); err != nil {
			t.Fatalf("%s DeepVerify: %v", stage, err)
		}
		buf := make([]byte, 8192)
		for _, w := range wants {
			loc, data, term, compacted, ok, err := eng.LookupAndRead(w.group, w.index, buf)
			if err != nil || compacted || !ok || term != w.term || !bytes.Equal(data, w.data) {
				t.Fatalf("%s LookupAndRead(%d,%d): term=%d compacted=%v ok=%v len=%d want=%d err=%v", stage, w.group, w.index, term, compacted, ok, len(data), len(w.data), err)
			}
			gotLoc, err := eng.ReadLocation(loc, buf)
			if err != nil || !bytes.Equal(gotLoc, w.data) {
				t.Fatalf("%s ReadLocation(%d,%d): len=%d want=%d err=%v", stage, w.group, w.index, len(gotLoc), len(w.data), err)
			}
			l2, term2, comp2, ok2, lease, err := eng.LookupExactLease(w.group, w.index)
			if err != nil || comp2 || !ok2 || term2 != w.term || !lease.Valid() {
				t.Fatalf("%s LookupExactLease(%d,%d): term=%d comp=%v ok=%v valid=%v err=%v", stage, w.group, w.index, term2, comp2, ok2, lease.Valid(), err)
			}
			gotLease, err := lease.Read(l2, buf)
			lease.Close()
			if err != nil || !bytes.Equal(gotLease, w.data) {
				t.Fatalf("%s lease.Read(%d,%d): len=%d want=%d err=%v", stage, w.group, w.index, len(gotLease), len(w.data), err)
			}
		}
		// Verify shared blob metadata stayed exact across seal & reopen.
		s3, ok := eng.Group(3)
		if !ok || len(s3.Entries) != 2 {
			t.Fatalf("%s group 3 state=%+v ok=%v", stage, s3, ok)
		}
		if s3.Entries[0].Offset != s3.Entries[1].Offset || s3.Entries[0].FrameOffset == 0 || s3.Entries[0].FrameOffset != s3.Entries[1].FrameOffset || s3.Entries[0].Bytes != uint64(len(blob)) || s3.Entries[1].DataOffset != 1024 || s3.Entries[1].DataBytes != 1024 {
			t.Fatalf("%s group 3 blob entries=%+v", stage, s3.Entries)
		}
	}

	verifyAll("active", e)

	if err := e.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	if err := e.ReserveReaders(2); err != nil {
		t.Fatal(err)
	}
	verifyAll("sealed", e)

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenEngineAuthenticated(dir, testLogID, testAuthKey)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.ReserveReaders(2); err != nil {
		t.Fatal(err)
	}
	verifyAll("reopened", reopened)
}

func TestWaveLZ4CorruptionAndBombRejection(t *testing.T) {
	// 1. Build a valid compressed frame for unit-level corruption & bomb tests.
	e := &Engine{
		frameBuf:     make([]byte, 0, 16<<10),
		eventScratch: make([]segmentEvent, 0, 16),
	}
	payload := makeCompressiblePayload(4096)
	rawFrame, _, _, err := e.prepareWave(Wave{ID: waveID(1), Batches: []ReadyBatch{{
		GroupID: 1, Entries: []Entry{{Index: 1, Term: 1, Data: payload}},
	}}}, false)
	if err != nil {
		t.Fatal(err)
	}
	compFrame, kind := e.maybeCompressWaveFrame(rawFrame)
	if kind != RecordWaveLZ4 {
		t.Fatalf("expected RecordWaveLZ4, got %d", kind)
	}
	validFrame := bytes.Clone(compFrame)
	sealWaveHeader(validFrame, RecordWaveLZ4, 1, waveID(1))
	if _, _, _, comp, err := decodeWaveFrameForEngine(validFrame, 1, nil); err != nil || !comp {
		t.Fatalf("valid compressed frame decode: comp=%v err=%v", comp, err)
	}

	corruptCases := map[string]func([]byte) []byte{
		"header kind flip": func(src []byte) []byte {
			f := bytes.Clone(src)
			f[4] ^= 0x01
			return f
		},
		"header seq flip": func(src []byte) []byte {
			f := bytes.Clone(src)
			f[8] ^= 0x01
			return f
		},
		"payload crc flip": func(src []byte) []byte {
			f := bytes.Clone(src)
			f[32] ^= 0x01
			return f
		},
		"digest bit flip with resealed crc": func(src []byte) []byte {
			f := bytes.Clone(src)
			f[40] ^= 0x01
			sealWaveHeader(f, RecordWaveLZ4, 1, waveID(1))
			return f
		},
		"compressed body bit flip": func(src []byte) []byte {
			f := bytes.Clone(src)
			f[len(f)-1] ^= 0x01
			return f
		},
		"bomb rawLen max uint32": func(src []byte) []byte {
			f := bytes.Clone(src)
			binary.LittleEndian.PutUint32(f[72:76], math.MaxUint32)
			sealWaveHeader(f, RecordWaveLZ4, 1, waveID(1))
			return f
		},
		"bomb rawLen exceeds maxRecordBytes": func(src []byte) []byte {
			f := bytes.Clone(src)
			binary.LittleEndian.PutUint32(f[72:76], maxRecordBytes)
			sealWaveHeader(f, RecordWaveLZ4, 1, waveID(1))
			return f
		},
		"bomb rawLen below threshold": func(src []byte) []byte {
			f := bytes.Clone(src)
			binary.LittleEndian.PutUint32(f[72:76], waveLZ4MinPayloadBytes-1)
			sealWaveHeader(f, RecordWaveLZ4, 1, waveID(1))
			return f
		},
		"bomb truncated lz4 output (rawLen larger than stream)": func(src []byte) []byte {
			f := bytes.Clone(src)
			rawLen := binary.LittleEndian.Uint32(f[72:76])
			binary.LittleEndian.PutUint32(f[72:76], rawLen+512)
			sealWaveHeader(f, RecordWaveLZ4, 1, waveID(1))
			return f
		},
		"bomb expanding lz4 output (rawLen smaller than stream)": func(src []byte) []byte {
			f := bytes.Clone(src)
			rawLen := binary.LittleEndian.Uint32(f[72:76])
			binary.LittleEndian.PutUint32(f[72:76], rawLen-512)
			sealWaveHeader(f, RecordWaveLZ4, 1, waveID(1))
			return f
		},
		"non-shrinking canonical violation": func(_ []byte) []byte {
			rawLen := uint32(waveLZ4MinPayloadBytes)
			raw := make([]byte, rawLen)
			var comp lz4.Compressor
			dst := make([]byte, lz4.CompressBlockBound(len(raw)))
			n, _ := comp.CompressBlock(raw, dst)
			// Pad frame so len(frame)-72 >= rawLen.
			f := make([]byte, 72+rawLen)
			copy(f[76:], dst[:n])
			digest := sha256.Sum256(raw)
			copy(f[40:72], digest[:])
			binary.LittleEndian.PutUint32(f[72:76], rawLen)
			sealWaveHeader(f, RecordWaveLZ4, 1, waveID(1))
			return f
		},
	}

	for name, mutate := range corruptCases {
		t.Run(name, func(t *testing.T) {
			bad := mutate(validFrame)
			if _, _, _, _, err := decodeWaveFrameForEngine(bad, 1, nil); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("decode(%s) err=%v want ErrCorrupt", name, err)
			}
		})
	}

	// 2. On-disk bit-flip rejected by ReadLocation, LookupAndRead, lease.Read, and reopen.
	dir := t.TempDir()
	eng, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Reserve(64<<10, 64, 16); err != nil {
		t.Fatal(err)
	}
	if err := eng.ReserveGroup(1, 16); err != nil {
		t.Fatal(err)
	}
	if err := eng.PersistWave(Wave{ID: waveID(1), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 1, Data: payload}}}}}); err != nil {
		t.Fatal(err)
	}
	state, _ := eng.Group(1)
	loc := state.Entries[0]
	if loc.FrameOffset == 0 {
		t.Fatal("expected compressed frame")
	}
	_, total, _ := readActiveFrameHeaderAt(t, eng, int64(loc.FrameOffset))
	flipOff := int64(loc.FrameOffset + total - 1)
	var orig [1]byte
	if _, err := eng.log.active.ReadAt(orig[:], flipOff); err != nil {
		t.Fatal(err)
	}
	orig[0] ^= 0x80
	if _, err := eng.log.active.WriteAt(orig[:], flipOff); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(payload))
	if _, err := eng.ReadLocation(loc, buf); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadLocation after bit-flip err=%v want ErrCorrupt", err)
	}
	if _, _, _, _, _, err := eng.LookupAndRead(1, 1, buf); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("LookupAndRead after bit-flip err=%v want ErrCorrupt", err)
	}
	_, _, _, _, lease, err := eng.LookupExactLease(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, leaseErr := lease.Read(loc, buf)
	lease.Close()
	if !errors.Is(leaseErr, ErrCorrupt) {
		t.Fatalf("lease.Read after bit-flip err=%v want ErrCorrupt", leaseErr)
	}
	_ = eng.Close()
	if _, err := OpenEngineAuthenticated(dir, testLogID, testAuthKey); err == nil {
		t.Fatal("expected OpenEngineAuthenticated to reject corrupted RecordWaveLZ4")
	}
}

func TestWaveLZ4CrashRecoveryAndTornWrite(t *testing.T) {
	dir := t.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Reserve(64<<10, 64, 16); err != nil {
		t.Fatal(err)
	}
	if err := e.ReserveGroup(1, 16); err != nil {
		t.Fatal(err)
	}
	p1 := makeCompressiblePayload(2048)
	p2 := makeCompressiblePayload(4096)
	if err := e.PersistWave(Wave{ID: waveID(1), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 1, Data: p1}}}}}); err != nil {
		t.Fatal(err)
	}
	goodEnd := e.log.activeOffset

	// Simulate torn RecordWaveLZ4 write at EOF (truncated payload with zero-filled tail).
	var tornHdr [recordHeaderBytes]byte
	binary.LittleEndian.PutUint32(tornHdr[0:4], 512)
	binary.LittleEndian.PutUint16(tornHdr[4:6], RecordWaveLZ4)
	binary.LittleEndian.PutUint16(tornHdr[6:8], canonicalFormatMarker)
	binary.LittleEndian.PutUint64(tornHdr[8:16], 2)
	id2 := waveID(2)
	copy(tornHdr[16:32], id2[:])
	binary.LittleEndian.PutUint32(tornHdr[36:40], crc32.Checksum(tornHdr[:36], crcTable))
	torn := make([]byte, 200)
	copy(torn, tornHdr[:])
	if _, err := e.log.active.WriteAt(torn, int64(goodEnd)); err != nil {
		t.Fatal(err)
	}
	_ = e.Close()

	reopened, err := OpenEngineAuthenticated(dir, testLogID, testAuthKey)
	if err != nil {
		t.Fatalf("reopen with torn RecordWaveLZ4 tail: %v", err)
	}
	if reopened.Sequence() != 1 || reopened.log.activeOffset != goodEnd {
		t.Fatalf("recovered seq=%d off=%d want seq=1 off=%d", reopened.Sequence(), reopened.log.activeOffset, goodEnd)
	}
	if err := reopened.DeepVerify(); err != nil {
		t.Fatalf("DeepVerify after torn recovery: %v", err)
	}

	// Verify isTornActiveTail detects a subsequent valid RecordWaveLZ4 frame
	// and refuses to drop it as a torn tail.
	if err := reopened.Reserve(64<<10, 64, 16); err != nil {
		t.Fatal(err)
	}
	if err := reopened.ReserveGroup(1, 16); err != nil {
		t.Fatal(err)
	}
	rawFrame, _, _, err := reopened.prepareWave(Wave{ID: waveID(3), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 2, Term: 1, Data: p2}}}}}, false)
	if err != nil {
		t.Fatal(err)
	}
	compFrame, kind := reopened.maybeCompressWaveFrame(rawFrame)
	if kind != RecordWaveLZ4 {
		t.Fatalf("expected RecordWaveLZ4, got %d", kind)
	}
	frame3 := bytes.Clone(compFrame)
	sealWaveHeader(frame3, RecordWaveLZ4, 2, waveID(3))
	gap := make([]byte, 64)
	if _, err := reopened.log.active.WriteAt(gap, int64(goodEnd)); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.log.active.WriteAt(frame3, int64(goodEnd)+int64(len(gap))); err != nil {
		t.Fatal(err)
	}
	scanEnd := goodEnd + uint64(len(gap)) + uint64(len(frame3))
	if reopened.isTornActiveTail(goodEnd, scanEnd) {
		t.Fatal("isTornActiveTail returned true despite valid subsequent RecordWaveLZ4 frame")
	}
	_ = reopened.Close()
	if _, err := OpenEngineAuthenticated(dir, testLogID, testAuthKey); err == nil {
		t.Fatal("expected OpenEngineAuthenticated to fail instead of truncating valid subsequent RecordWaveLZ4 frame")
	}
}

func TestWaveLZ4ConcurrentReadsRace(t *testing.T) {
	dir := t.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.Reserve(64<<10, 512, 64); err != nil {
		t.Fatal(err)
	}
	if err := e.ReserveGroup(1, 64); err != nil {
		t.Fatal(err)
	}
	const waves = 8
	payloads := make([][]byte, waves)
	for i := range waves {
		payloads[i] = makeCompressiblePayload(2048 + i*256)
		if err := e.PersistWave(Wave{ID: waveID(uint64(i + 1)), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: uint64(i + 1), Term: 1, Data: payloads[i]}}}}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	if err := e.ReserveReaders(2); err != nil {
		t.Fatal(err)
	}
	// Also append active compressed waves to race both active & sealed readers.
	for i := range waves {
		idx := uint64(waves + i + 1)
		if err := e.PersistWave(Wave{ID: waveID(idx), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: idx, Term: 1, Data: payloads[i]}}}}}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 8192)
			for iter := range 32 {
				idx := uint64((iter % (waves * 2)) + 1)
				want := payloads[(idx-1)%waves]
				loc, data, _, compacted, ok, err := e.LookupAndRead(1, idx, buf)
				if err != nil || compacted || !ok || !bytes.Equal(data, want) {
					errCh <- fmt.Errorf("LookupAndRead(%d): err=%v comp=%v ok=%v len=%d want=%d", idx, err, compacted, ok, len(data), len(want))
					return
				}
				got, err := e.ReadLocation(loc, buf)
				if err != nil || !bytes.Equal(got, want) {
					errCh <- fmt.Errorf("ReadLocation(%d): err=%v len=%d want=%d", idx, err, len(got), len(want))
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestWaveLZ4WarmZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.SetDataSyncForTesting(func(*os.File) error { return nil })
	if err := e.Reserve(64<<10, 4096, 128); err != nil {
		t.Fatal(err)
	}
	if err := e.ReserveGroup(1, 512); err != nil {
		t.Fatal(err)
	}
	payload := makeCompressiblePayload(4096)
	var seq uint64
	batches := []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 1, Data: payload}}}}
	persist := func() {
		seq++
		var wID WaveID
		binary.LittleEndian.PutUint64(wID[:8], seq)
		batches[0].Entries[0].Index = seq
		if err := e.PersistWave(Wave{ID: wID, Batches: batches}); err != nil {
			t.Fatalf("PersistWave seq=%d: %v", seq, err)
		}
	}
	persist()
	if a := testing.AllocsPerRun(64, persist); a != 0 {
		t.Fatalf("PersistWave LZ4 warm allocated %v times, want 0", a)
	}
	state, _ := e.Group(1)
	loc := state.Entries[0]
	if loc.FrameOffset == 0 {
		t.Fatal("expected compressed frame")
	}
	buf := make([]byte, len(payload))
	readFn := func() {
		got, rerr := e.ReadLocation(loc, buf)
		if rerr != nil || len(got) != len(payload) {
			t.Fatalf("ReadLocation len=%d err=%v", len(got), rerr)
		}
	}
	readFn()
	if a := testing.AllocsPerRun(100, readFn); a != 0 {
		t.Fatalf("ReadLocation LZ4 active warm allocated %v times, want 0", a)
	}
	// Rotate and verify sealed compressed read is also 0 allocs warm.
	if err := e.Rotate(nil); err != nil {
		t.Fatal(err)
	}
	if err := e.WaitSeal(); err != nil {
		t.Fatal(err)
	}
	if err := e.ReserveReaders(1); err != nil {
		t.Fatal(err)
	}
	if err := e.PrepareSegment(loc.SegmentID); err != nil {
		t.Fatal(err)
	}
	readFn()
	if a := testing.AllocsPerRun(100, readFn); a != 0 {
		t.Fatalf("ReadLocation LZ4 sealed warm allocated %v times, want 0", a)
	}
}

func TestWaveLZ4DiskFootprintReduction(t *testing.T) {
	for _, size := range []int{2048, 4096, 16384} {
		t.Run(fmt.Sprintf("payload_%dB", size), func(t *testing.T) {
			e, err := CreateEngineAuthenticated(t.TempDir(), testLogID, testAuthKey, 64<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			if err := e.Reserve(64<<10, 4096, 128); err != nil {
				t.Fatal(err)
			}
			if err := e.ReserveGroup(1, 128); err != nil {
				t.Fatal(err)
			}
			e.SetDataSyncForTesting(func(*os.File) error { return nil })
			payload := makeCompressiblePayload(size)
			const waves = 64
			var uncompressedBytes, compressedBytes uint64
			for i := 1; i <= waves; i++ {
				w := Wave{ID: waveID(uint64(i)), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: uint64(i), Term: 1, Data: payload}}}}}
				raw, _, _, err := e.prepareWave(w, false)
				if err != nil {
					t.Fatal(err)
				}
				uncompressedBytes += uint64(len(raw))
				before := e.log.activeOffset
				if err := e.PersistWave(w); err != nil {
					t.Fatal(err)
				}
				compressedBytes += e.log.activeOffset - before
			}
			ratio := float64(uncompressedBytes) / float64(compressedBytes)
			saved := 100.0 * (1.0 - float64(compressedBytes)/float64(uncompressedBytes))
			t.Logf("waves=%d payload=%dB: uncompressed=%dB compressed=%dB saved=%.1f%% ratio=%.2fx", waves, size, uncompressedBytes, compressedBytes, saved, ratio)
			if compressedBytes >= uncompressedBytes {
				t.Fatalf("expected compressed < uncompressed: %d >= %d", compressedBytes, uncompressedBytes)
			}
		})
	}
}

func BenchmarkWaveLZ4PersistAndRead(b *testing.B) {
	for _, size := range []int{4096, 16384} {
		b.Run(fmt.Sprintf("payload_%dB", size), func(b *testing.B) {
			dir := b.TempDir()
			e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 64<<20)
			if err != nil {
				b.Fatal(err)
			}
			defer e.Close()
			e.SetDataSyncForTesting(func(*os.File) error { return nil })
			if err := e.Reserve(64<<10, 4096, 128); err != nil {
				b.Fatal(err)
			}
			if err := e.ReserveGroup(1, 4096); err != nil {
				b.Fatal(err)
			}
			payload := makeCompressiblePayload(size)
			w := Wave{ID: waveID(1), Batches: []ReadyBatch{{GroupID: 1, Entries: []Entry{{Index: 1, Term: 1, Data: payload}}}}}
			raw, _, _, err := e.prepareWave(w, false)
			if err != nil {
				b.Fatal(err)
			}
			uncompLen := uint64(len(raw))
			before := e.log.activeOffset
			if err := e.PersistWave(w); err != nil {
				b.Fatal(err)
			}
			compLen := e.log.activeOffset - before
			state, _ := e.Group(1)
			loc := state.Entries[0]
			buf := make([]byte, size)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := e.ReadLocation(loc, buf); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(uncompLen), "rawB/wave")
			b.ReportMetric(float64(compLen), "walB/wave")
			b.ReportMetric(float64(uncompLen)/float64(compLen), "ratio")
		})
	}
}
