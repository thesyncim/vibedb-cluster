package rafttransport

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb-cluster/internal/raftmodel"
)

const (
	// frameLZ4MinPayloadBytes is the minimum canonical uncompressed ordinary
	// payload size eligible for optional frameFlagLZ4 compression.
	frameLZ4MinPayloadBytes = 512
	// frameLZ4HeaderBytes stores the big-endian uint32 uncompressed canonical
	// payload length at the front of a frameFlagLZ4 wire payload.
	frameLZ4HeaderBytes = 4
)

// frameLZ4Encoder holds a reusable LZ4 block compressor and bounded scratch
// buffer for standalone StaticRegistry.EncodeOutbound calls.
type frameLZ4Encoder struct {
	comp    lz4.Compressor
	scratch []byte
}

func resetFrameLZ4Encoder(enc *frameLZ4Encoder) bool {
	if enc == nil {
		return false
	}
	if cap(enc.scratch) > DefaultRetainedFrameBytes {
		enc.scratch = nil
	} else {
		enc.scratch = enc.scratch[:0]
	}
	return true
}

// compressLZ4Block compresses raw into dst, succeeding only when the wire
// payload (frameLZ4HeaderBytes + compressed bytes) is strictly smaller than
// len(raw). dst must have capacity/length sufficient for
// len(raw) - frameLZ4HeaderBytes - 1; callers that pass a smaller slice get
// ok == false when the compressed output does not fit.
func compressLZ4Block(comp *lz4.Compressor, raw, dst []byte) (int, bool) {
	if comp == nil || len(raw) < frameLZ4MinPayloadBytes ||
		uint64(len(raw)) > uint64(raftmodel.MaxInboundMessageBytes) ||
		uint64(len(raw)) > math.MaxUint32 {
		return 0, false
	}
	maxCompressed := len(raw) - frameLZ4HeaderBytes - 1
	if maxCompressed <= 0 || len(dst) < maxCompressed {
		return 0, false
	}
	n, err := comp.CompressBlock(raw, dst[:maxCompressed])
	if err != nil || n <= 0 || frameLZ4HeaderBytes+n >= len(raw) {
		return 0, false
	}
	return n, true
}

// parseLZ4Payload validates the wire framing of a frameFlagLZ4 payload without
// allocating. It fails closed on truncation, threshold violations, lengths
// above MaxInboundMessageBytes (zip-bomb guard), and non-shrinking payloads.
func parseLZ4Payload(payload []byte) (rawLen int, compressed []byte, err error) {
	if len(payload) <= frameLZ4HeaderBytes {
		return 0, nil, fmt.Errorf("%w: truncated lz4 payload", ErrInvalidFrame)
	}
	rawLenU32 := binary.BigEndian.Uint32(payload[:frameLZ4HeaderBytes])
	if rawLenU32 < frameLZ4MinPayloadBytes {
		return 0, nil, fmt.Errorf("%w: noncanonical lz4 payload below threshold", ErrInvalidFrame)
	}
	if uint64(rawLenU32) > uint64(raftmodel.MaxInboundMessageBytes) {
		return 0, nil, ErrFrameTooLarge
	}
	rawLen = int(rawLenU32)
	if len(payload) >= rawLen {
		return 0, nil, fmt.Errorf("%w: noncanonical lz4 payload does not shrink frame", ErrInvalidFrame)
	}
	return rawLen, payload[frameLZ4HeaderBytes:], nil
}

// decompressLZ4Payload validates and decompresses a frameFlagLZ4 wire payload
// into dst (reusing its backing array when large enough). Output is capped at
// the exact validated rawLen to prevent zip-bomb expansion.
func decompressLZ4Payload(payload, dst []byte) (raw, scratch []byte, err error) {
	rawLen, compressed, err := parseLZ4Payload(payload)
	if err != nil {
		return nil, dst, err
	}
	if cap(dst) < rawLen {
		dst = make([]byte, rawLen)
	} else {
		dst = dst[:rawLen]
	}
	out := dst[:rawLen:rawLen]
	n, decErr := lz4.UncompressBlock(compressed, out)
	if decErr != nil {
		return nil, dst, fmt.Errorf("%w: lz4 decompress: %w", ErrInvalidFrame, decErr)
	}
	if n != rawLen {
		return nil, dst, fmt.Errorf("%w: lz4 decompressed length mismatch", ErrInvalidFrame)
	}
	return out, dst, nil
}

// tryCompressEncodedFrame compresses the payload of an already-encoded
// uncompressed ordinary frame starting at start, returning the original slice
// unchanged unless LZ4 strictly shrinks the wire frame.
func (registry *StaticRegistry) tryCompressEncodedFrame(encoded []byte, start int) []byte {
	rawPayload := encoded[start+FrameHeaderBytes:]
	maxCompressed := len(rawPayload) - frameLZ4HeaderBytes - 1
	if maxCompressed <= 0 {
		return encoded
	}
	enc := registry.lz4Encoders.Get()
	if cap(enc.scratch) < maxCompressed {
		enc.scratch = make([]byte, maxCompressed)
	} else {
		enc.scratch = enc.scratch[:maxCompressed]
	}
	if n, ok := compressLZ4Block(&enc.comp, rawPayload, enc.scratch); ok {
		header := encoded[start : start+FrameHeaderBytes]
		header[7] = frameFlagLZ4
		binary.BigEndian.PutUint32(header[96:100], uint32(frameLZ4HeaderBytes+n))
		binary.BigEndian.PutUint32(encoded[start+FrameHeaderBytes:start+FrameHeaderBytes+frameLZ4HeaderBytes], uint32(len(rawPayload)))
		copy(encoded[start+FrameHeaderBytes+frameLZ4HeaderBytes:], enc.scratch[:n])
		encoded = encoded[:start+FrameHeaderBytes+frameLZ4HeaderBytes+n]
	}
	registry.lz4Encoders.Put(enc)
	return encoded
}

// appendOrdinaryRecord writes a single stream record (4-byte length prefix +
// frame) into dst, compressing the payload with frameFlagLZ4 when eligible and
// strictly smaller. dst must have length >= len(frame)+StreamRecordHeaderBytes.
// When onlyIfCompressed is true, dst is left unmodified and (0, false) is
// returned if compression does not strictly shrink the frame.
func appendOrdinaryRecord(comp **lz4.Compressor, dst, frame []byte, onlyIfCompressed bool) (int, bool) {
	if len(frame) >= FrameHeaderBytes+frameLZ4MinPayloadBytes &&
		frame[6] == frameKindOrdinary && frame[7] == 0 {
		if *comp == nil {
			*comp = new(lz4.Compressor)
		}
		rawPayload := frame[FrameHeaderBytes:]
		maxCompressed := len(rawPayload) - frameLZ4HeaderBytes - 1
		payloadDst := dst[StreamRecordHeaderBytes+FrameHeaderBytes+frameLZ4HeaderBytes:]
		if len(payloadDst) >= maxCompressed {
			if n, ok := compressLZ4Block(*comp, rawPayload, payloadDst); ok {
				wirePayload := frameLZ4HeaderBytes + n
				wireFrame := FrameHeaderBytes + wirePayload
				binary.BigEndian.PutUint32(dst[:StreamRecordHeaderBytes], uint32(wireFrame))
				copy(dst[StreamRecordHeaderBytes:StreamRecordHeaderBytes+FrameHeaderBytes], frame[:FrameHeaderBytes])
				dst[StreamRecordHeaderBytes+7] = frameFlagLZ4
				binary.BigEndian.PutUint32(dst[StreamRecordHeaderBytes+96:StreamRecordHeaderBytes+100], uint32(wirePayload))
				binary.BigEndian.PutUint32(
					dst[StreamRecordHeaderBytes+FrameHeaderBytes:StreamRecordHeaderBytes+FrameHeaderBytes+frameLZ4HeaderBytes],
					uint32(len(rawPayload)),
				)
				return StreamRecordHeaderBytes + wireFrame, true
			}
		}
	}
	if onlyIfCompressed {
		return 0, false
	}
	binary.BigEndian.PutUint32(dst[:StreamRecordHeaderBytes], uint32(len(frame)))
	n := copy(dst[StreamRecordHeaderBytes:], frame)
	return StreamRecordHeaderBytes + n, true
}
