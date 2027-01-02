package seglog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/pkg/storeio/zerospan"
	"hash/crc32"
	"io"

	pb "go.etcd.io/raft/v3/raftpb"
)

func inspectWaveHeader(header []byte) (uint64, bool, error) {
	if len(header) != recordHeaderBytes || binary.LittleEndian.Uint16(header[6:8]) != canonicalFormatMarker || binary.LittleEndian.Uint32(header[36:40]) != crc32.Checksum(header[:36], crcTable) {
		return 0, false, ErrCorrupt
	}
	kind := binary.LittleEndian.Uint16(header[4:6])
	total := uint64(binary.LittleEndian.Uint32(header[:4]))
	switch kind {
	case RecordWave:
		if total < 72 || total > maxRecordBytes {
			return 0, false, ErrCorrupt
		}
		return total, false, nil
	case RecordWaveLZ4:
		if total <= waveLZ4HeaderBytes || total > maxRecordBytes {
			return 0, false, ErrCorrupt
		}
		return total, true, nil
	default:
		return 0, false, ErrCorrupt
	}
}

func isAllZeroBytes(data []byte) bool {
	return len(data) > 0 && allZero(data)
}

// isTornWavePayload distinguishes an un-acked EOF wave whose inode size grew
// before payload blocks hit disk (unwritten zero-filled digest/body/tail,
// including 512-byte sector / 4 KiB block boundary tears leaving < 16 trailing
// zero bytes) from bit-rot inside a previously committed complete wave.
func isTornWavePayload(frame []byte, off uint64) bool {
	if len(frame) < 72 {
		return false
	}
	if isAllZeroBytes(frame[recordHeaderBytes:72]) || isAllZeroBytes(frame[72:]) {
		return true
	}
	tz := zerospan.Trailing(frame[recordHeaderBytes:])
	if tz >= 16 {
		return true
	}
	return tz > 0 && (off+uint64(len(frame)-tz))%512 == 0
}

// isTornWaveHeader distinguishes an un-acked EOF wave whose header was zeroed
// or partially written before crash from bit-rot inside a previously committed
// complete wave's header.
func (e *Engine) isTornWaveHeader(frameHeader []byte, off, scanEnd uint64) bool {
	const maxTornActiveTailBytes = maxRecordBytes + (64 << 10)
	if scanEnd <= off || scanEnd-off > maxTornActiveTailBytes {
		return false
	}
	// Too short to hold a minimal complete wave (40B header + 32B digest).
	if scanEnd-off < 72 {
		return true
	}
	// Completely unwritten header block (e.g. inode EOF grew, blocks zero-filled).
	if isAllZeroBytes(frameHeader) {
		return true
	}
	// Header straddles a 512-byte sector boundary and one half stayed unwritten.
	if off/512 != (off+recordHeaderBytes-1)/512 {
		split := 512 - int(off%512)
		if split > 0 && split < len(frameHeader) && (isAllZeroBytes(frameHeader[:split]) || isAllZeroBytes(frameHeader[split:])) {
			return true
		}
	}
	// Partial header write where no payload bytes ever landed after the header.
	return e.isAllZeroActiveRange(off+recordHeaderBytes, scanEnd)
}

func (e *Engine) isAllZeroActiveRange(start, end uint64) bool {
	if end <= start {
		return true
	}
	const chunkBytes = 64 << 10
	buf := make([]byte, min(chunkBytes, int(end-start)))
	for pos := start; pos < end; {
		toRead := min(uint64(len(buf)), end-pos)
		n, err := e.log.active.ReadAt(buf[:toRead], int64(pos))
		if n <= 0 {
			return false
		}
		if !isAllZeroBytes(buf[:n]) {
			return false
		}
		pos += uint64(n)
		if err != nil && !errors.Is(err, io.EOF) {
			return false
		}
	}
	return true
}

// isTornActiveTail verifies that [off, scanEnd) can be a single un-acked torn
// wave write at EOF and does not precede any subsequent valid wave frame.
func (e *Engine) isTornActiveTail(off, scanEnd uint64) bool {
	const maxTornActiveTailBytes = maxRecordBytes + (64 << 10)
	if scanEnd <= off || scanEnd-off > maxTornActiveTailBytes {
		return false
	}
	var markerRaw, markerLZ4 [4]byte
	binary.LittleEndian.PutUint16(markerRaw[0:2], RecordWave)
	binary.LittleEndian.PutUint16(markerRaw[2:4], canonicalFormatMarker)
	binary.LittleEndian.PutUint16(markerLZ4[0:2], RecordWaveLZ4)
	binary.LittleEndian.PutUint16(markerLZ4[2:4], canonicalFormatMarker)
	const scanChunkBytes = 64 << 10
	buf := make([]byte, scanChunkBytes)
	candHeader := make([]byte, recordHeaderBytes)
	var rawBuf []byte
	pos := off + 5 // cand = pos - 4 >= off + 1
	for pos < scanEnd {
		toRead := min(uint64(len(buf)), scanEnd-pos)
		n, err := e.log.active.ReadAt(buf[:toRead], int64(pos))
		if n <= 0 {
			return false
		}
		window := buf[:n]
		search := 0
		for search < len(window) {
			idxRaw := bytes.Index(window[search:], markerRaw[:])
			idxLZ4 := bytes.Index(window[search:], markerLZ4[:])
			idx := idxRaw
			if idx < 0 || (idxLZ4 >= 0 && idxLZ4 < idx) {
				idx = idxLZ4
			}
			if idx < 0 {
				break
			}
			cand := pos + uint64(search+idx) - 4
			if cand > off && scanEnd-cand >= recordHeaderBytes {
				if _, readErr := e.log.active.ReadAt(candHeader, int64(cand)); readErr == nil {
					if total, _, hdrErr := inspectWaveHeader(candHeader); hdrErr == nil && total <= scanEnd-cand {
						seq := binary.LittleEndian.Uint64(candHeader[8:16])
						if seq > e.sequence {
							candFrame := make([]byte, total)
							copy(candFrame, candHeader)
							if _, readErr := e.log.active.ReadAt(candFrame[recordHeaderBytes:], int64(cand+recordHeaderBytes)); readErr == nil {
								var decErr error
								_, _, _, _, rawBuf, decErr = decodeWaveFrameWithBuf(candFrame, seq, e, rawBuf)
								if decErr == nil {
									return false
								}
							}
						}
					}
				}
			}
			search += idx + 1
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return false
		}
		if pos+uint64(n) >= scanEnd || n <= 3 {
			break
		}
		pos += uint64(n) - 3
	}
	return true
}

func decodeWaveFrameForEngine(frame []byte, expectedSequence uint64, engine *Engine) (WaveID, [32]byte, []ReadyBatch, bool, error) {
	id, digest, batches, compressed, _, err := decodeWaveFrameWithBuf(frame, expectedSequence, engine, nil)
	return id, digest, batches, compressed, err
}

func decodeWaveFrameWithBuf(frame []byte, expectedSequence uint64, engine *Engine, rawBuf []byte) (WaveID, [32]byte, []ReadyBatch, bool, []byte, error) {
	if len(frame) < 72 {
		return WaveID{}, [32]byte{}, nil, false, rawBuf, ErrCorrupt
	}
	total, compressed, err := inspectWaveHeader(frame[:40])
	if err != nil || total != uint64(len(frame)) || binary.LittleEndian.Uint64(frame[8:16]) != expectedSequence || binary.LittleEndian.Uint32(frame[32:36]) != crc32.Checksum(frame[40:], crcTable) {
		return WaveID{}, [32]byte{}, nil, false, rawBuf, ErrCorrupt
	}
	var id WaveID
	copy(id[:], frame[16:32])
	if id == (WaveID{}) {
		return id, [32]byte{}, nil, false, rawBuf, ErrCorrupt
	}
	payload := frame[72:]
	if compressed {
		payload, rawBuf, err = decompressWavePayload(frame, rawBuf)
		if err != nil {
			return id, [32]byte{}, nil, true, rawBuf, ErrCorrupt
		}
	}
	var stored [32]byte
	copy(stored[:], frame[40:72])
	var digest [32]byte
	if engine != nil {
		digest = engine.waveDigest(payload, expectedSequence, id)
	} else {
		digest = sha256.Sum256(payload)
	}
	if stored != digest {
		return id, digest, nil, compressed, rawBuf, ErrCorrupt
	}
	cursor := canonicalCursor{data: payload}
	count := cursor.uvarint()
	if cursor.err != nil || count == 0 || count > uint64(len(cursor.data)-cursor.off)/3 {
		return id, digest, nil, compressed, rawBuf, ErrCorrupt
	}
	batches := make([]ReadyBatch, 0, count)
	previous := uint64(0)
	for range count {
		delta := cursor.uvarint()
		if cursor.err != nil || delta == 0 || previous > ^uint64(0)-delta {
			return id, digest, nil, compressed, rawBuf, ErrCorrupt
		}
		group := previous + delta
		if group == engineWaveGroup {
			return id, digest, nil, compressed, rawBuf, ErrCorrupt
		}
		flags := cursor.byte()
		if cursor.err != nil || flags & ^byte(batchReplace|batchPrefix|batchCheckpoint|batchHard|batchTypes|batchIdentity|batchBlob|batchBegin) != 0 {
			return id, digest, nil, compressed, rawBuf, ErrCorrupt
		}
		batch := ReadyBatch{GroupID: group, ReadySpan: 1}
		if flags&batchIdentity != 0 {
			batch.NodeIncarnation = cursor.uvarint()
			batch.ReadyID = cursor.uvarint()
			if cursor.err != nil || batch.NodeIncarnation == 0 {
				return id, digest, nil, compressed, rawBuf, ErrCorrupt
			}
			if batch.ReadyID == 0 {
				version := cursor.uvarint()
				span := cursor.uvarint()
				batch.ReadyID = cursor.uvarint()
				if cursor.err != nil || version != readySpanVersion || span <= 1 || span > maxReadySpan || batch.ReadyID == 0 {
					return id, digest, nil, compressed, rawBuf, ErrCorrupt
				}
				batch.ReadySpan = span
			}
			cursor.fixed(batch.ReadyDigest[:])
			if cursor.err != nil || batch.ReadyDigest == ([16]byte{}) {
				return id, digest, nil, compressed, rawBuf, ErrCorrupt
			}
		}
		if flags&batchBegin != 0 {
			batch.BeginIncarnation = cursor.uvarint()
			if cursor.err != nil || batch.BeginIncarnation == 0 {
				return id, digest, nil, compressed, rawBuf, ErrCorrupt
			}
		}
		if flags&batchReplace != 0 {
			batch.ReplaceFrom = cursor.uvarint()
			if cursor.err != nil || batch.ReplaceFrom == 0 {
				return id, digest, nil, compressed, rawBuf, ErrCorrupt
			}
		}
		if flags&batchPrefix != 0 {
			batch.TruncateIndex = cursor.uvarint()
			batch.TruncateTerm = cursor.uvarint()
		}
		if flags&batchCheckpoint != 0 {
			var checkpoint Checkpoint
			cursor.fixed(checkpoint.ID[:])
			checkpoint.Index = cursor.uvarint()
			checkpoint.Term = cursor.uvarint()
			batch.Checkpoint = &checkpoint
		}
		if flags&batchHard != 0 {
			var hard HardState
			hard.Term = cursor.uvarint()
			hard.Vote = cursor.uvarint()
			hard.Commit = cursor.uvarint()
			batch.Hard = &hard
		}
		entryCount := cursor.uvarint()
		minimumEntryBytes := uint64(3)
		if flags&batchTypes != 0 {
			minimumEntryBytes++
		}
		if flags&batchBlob != 0 {
			minimumEntryBytes++
		}
		if cursor.err != nil || entryCount > uint64(len(cursor.data)-cursor.off)/minimumEntryBytes {
			return id, digest, nil, compressed, rawBuf, ErrCorrupt
		}
		batch.Entries = make([]Entry, 0, entryCount)
		for range entryCount {
			var entry Entry
			entry.Index = cursor.uvarint()
			entry.Term = cursor.uvarint()
			if flags&batchTypes != 0 {
				entryType := cursor.uvarint()
				if cursor.err != nil || entryType > uint64(pb.EntryConfChangeV2) {
					return id, digest, nil, compressed, rawBuf, ErrCorrupt
				}
				entry.Type = pb.EntryType(entryType)
			}
			if cursor.err != nil || !validEntryType(entry.Type) {
				return id, digest, nil, compressed, rawBuf, ErrCorrupt
			}
			if flags&batchBlob != 0 {
				entry.ExtentID = cursor.uvarint()
				entry.ExtentOffset = cursor.uvarint()
				entry.ExtentBytes = cursor.uvarint()
				entry.DataOffset = cursor.uvarint()
				entry.DataBytes = cursor.uvarint()
				if cursor.err != nil || entry.ExtentBytes < 16 || entry.ExtentOffset > ^uint64(0)-entry.ExtentBytes ||
					entry.DataOffset > ^uint64(0)-entry.DataBytes || entry.DataOffset+entry.DataBytes > entry.ExtentBytes-16 {
					return id, digest, nil, compressed, rawBuf, ErrCorrupt
				}
			} else {
				size := cursor.uvarint()
				if cursor.err != nil || size > uint64(len(cursor.data)-cursor.off) {
					return id, digest, nil, compressed, rawBuf, ErrCorrupt
				}
				entry.dataOffset = uint64(72 + cursor.off)
				entry.Data = cursor.take(int(size))
				if cursor.err != nil {
					return id, digest, nil, compressed, rawBuf, ErrCorrupt
				}
			}
			batch.Entries = append(batch.Entries, entry)
		}
		batches = append(batches, batch)
		previous = group
	}
	blobSize := cursor.uvarint()
	if cursor.err != nil || blobSize > uint64(len(cursor.data)-cursor.off) {
		return id, digest, nil, compressed, rawBuf, ErrCorrupt
	}
	blobOffset := uint64(72 + cursor.off)
	cursor.take(int(blobSize))
	if cursor.err != nil {
		return id, digest, nil, compressed, rawBuf, ErrCorrupt
	}
	for i := range batches {
		for j := range batches[i].Entries {
			entry := &batches[i].Entries[j]
			if entry.ExtentBytes == 0 {
				continue
			}
			if entry.ExtentOffset > blobSize || entry.ExtentBytes > blobSize-entry.ExtentOffset {
				return id, digest, nil, compressed, rawBuf, ErrCorrupt
			}
			entry.dataOffset = blobOffset + entry.ExtentOffset
		}
	}
	if err = validateWaveExtents(batches, blobSize); err != nil || !cursor.empty() {
		return id, digest, nil, compressed, rawBuf, ErrCorrupt
	}
	return id, digest, batches, compressed, rawBuf, nil
}

func (e *Engine) eventsForDecoded(batches []ReadyBatch, frameOffset, sequence uint64, id WaveID, digest [32]byte, compressed bool) ([]segmentEvent, error) {
	return e.eventsForDecodedInto(nil, batches, frameOffset, sequence, id, digest, compressed)
}

func (e *Engine) eventsForDecodedInto(dst []segmentEvent, batches []ReadyBatch, frameOffset, sequence uint64, id WaveID, digest [32]byte, compressed bool) ([]segmentEvent, error) {
	needed := 1 + len(batches)
	for i := range batches {
		needed += len(batches[i].Entries)
	}
	var events []segmentEvent
	if cap(dst) >= needed {
		events = dst[:0]
	} else {
		events = make([]segmentEvent, 0, needed)
	}
	for i := range batches {
		batch := &batches[i]
		g := e.groups[batch.GroupID]
		if g == nil {
			g = &engineGroup{owner: e, id: batch.GroupID}
			e.groups[batch.GroupID] = g
		}
		if _, err := validateBatch(g, batch); err != nil {
			return nil, fmt.Errorf("validate group %d durable-last %d hard=%+v truncate=%d/%d checkpoint=%+v batch entries=%d replace=%d prefix=%d/%d checkpoint=%+v hard=%+v: %w", batch.GroupID, durableLast(g), g.Hard, g.TruncateIndex, g.TruncateTerm, g.Checkpoint, len(batch.Entries), batch.ReplaceFrom, batch.TruncateIndex, batch.TruncateTerm, batch.Checkpoint, batch.Hard, err)
		}
		events = append(events, segmentEvent{Kind: eventWaveRef, GroupID: batch.GroupID, Index: sequence, Reference: id, Digest: digest})
		if batch.NodeIncarnation != 0 {
			events = append(events, segmentEvent{Kind: eventReadyState, GroupID: batch.GroupID, Incarnation: batch.NodeIncarnation, ReadyID: batch.ReadyID, ReadySpan: canonicalReadySpan(batch.ReadySpan), ReadyDigest: batch.ReadyDigest, Reference: id})
		}
		if batch.BeginIncarnation != 0 {
			events = append(events, segmentEvent{Kind: eventIncarnation, GroupID: batch.GroupID, Incarnation: batch.BeginIncarnation})
		}
		if batch.ReplaceFrom != 0 {
			predecessor, termErr := predecessorTerm(g, batch.ReplaceFrom)
			if termErr != nil {
				return nil, termErr
			}
			events = append(events, segmentEvent{Kind: RecordTruncateSuffix, GroupID: batch.GroupID, Index: batch.ReplaceFrom, Term: predecessor})
		}
		for _, entry := range batch.Entries {
			kind, bytes := eventKindForType(entry.Type), uint64(len(entry.Data))
			var reference [16]byte
			if entry.ExtentBytes != 0 {
				kind, bytes = blobEventKind(entry.Type), entry.ExtentBytes
				reference = id
			}
			// Match prepareWave: only authenticated blob extents carry a
			// BatchID in their entry route. Inline payloads have no extent AAD.
			entryOffset := frameOffset + entry.dataOffset
			var entryFrameOffset uint64
			if compressed {
				entryOffset = entry.dataOffset
				entryFrameOffset = frameOffset
			}
			events = append(events, segmentEvent{Kind: kind, GroupID: batch.GroupID, Index: entry.Index, Term: entry.Term, Offset: entryOffset, Bytes: bytes, DataOffset: entry.DataOffset, DataBytes: entry.DataBytes, FrameOffset: entryFrameOffset, ReadyID: entry.ExtentID, Reference: reference})
		}
		if batch.TruncateIndex != 0 {
			events = append(events, segmentEvent{Kind: eventPrefix, GroupID: batch.GroupID, Index: batch.TruncateIndex, Term: batch.TruncateTerm})
		}
		if batch.Checkpoint != nil {
			events = append(events, segmentEvent{Kind: eventCheckpoint, GroupID: batch.GroupID, Index: batch.Checkpoint.Index, Term: batch.Checkpoint.Term, Reference: batch.Checkpoint.ID})
		}
		if batch.Hard != nil {
			events = append(events, segmentEvent{Kind: eventHardState, GroupID: batch.GroupID, Term: batch.Hard.Term, Vote: batch.Hard.Vote, Commit: batch.Hard.Commit})
		}
	}
	events = append(events, segmentEvent{Kind: eventWave, GroupID: engineWaveGroup, Index: sequence, Reference: id, Digest: digest})
	return events, nil
}
