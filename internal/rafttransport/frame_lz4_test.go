package rafttransport

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb-cluster/internal/raftauthority"
	"github.com/thesyncim/vibedb-cluster/internal/raftmember"
	"github.com/thesyncim/vibedb-cluster/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func lz4TestAppMessage(from, to uint64, data []byte) *pb.Message {
	msg := frameTestMessage(pb.MsgApp, from, to)
	entryTerm := msg.GetTerm()
	entryIndex := msg.GetIndex() + 1
	entryType := pb.EntryNormal
	msg.Entries = []*pb.Entry{{
		Term:  &entryTerm,
		Index: &entryIndex,
		Type:  &entryType,
		Data:  data,
	}}
	return msg
}

func lz4TestCompressibleData(size int) []byte {
	pattern := []byte("vibedb-raft-wal-entry:table=orders,region=us-east-1,status=committed,amount=1024;")
	out := make([]byte, size)
	for off := 0; off < size; {
		off += copy(out[off:], pattern)
	}
	return out
}

func lz4TestIncompressibleData(size int) []byte {
	rng := rand.New(rand.NewPCG(0x5eed1234, 0x9abc5678))
	out := make([]byte, size)
	for i := 0; i < size; i += 8 {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], rng.Uint64())
		copy(out[i:], buf[:])
	}
	return out
}

func lz4WrapTestFrame(baseHeader []byte, flags byte, payload []byte) []byte {
	frame := make([]byte, FrameHeaderBytes+len(payload))
	copy(frame[:FrameHeaderBytes], baseHeader[:FrameHeaderBytes])
	frame[7] = flags
	binary.BigEndian.PutUint32(frame[96:100], uint32(len(payload)))
	copy(frame[FrameHeaderBytes:], payload)
	return frame
}

func TestFrameLZ4RoundTripSizesAndCompressibility(t *testing.T) {
	group := testGroup(201)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())

	sizes := []int{
		0, 1, 64, 480, 511, 512, 1024, 4096,
		16 << 10, 64 << 10, 256 << 10, 1 << 20, 2 << 20,
	}
	var slab InboundDecodeSlab
	for _, size := range sizes {
		t.Run("compressible", func(t *testing.T) {
			msg := lz4TestAppMessage(from, to, lz4TestCompressibleData(size))
			rawPayloadSize := sizeOrdinaryMessage(msg)
			outbound := raftmember.OutboundMessage{Group: group, From: from, To: to, Message: msg}

			frame, dstNode, err := sender.EncodeOutbound(nil, outbound)
			if err != nil {
				t.Fatalf("size=%d EncodeOutbound: %v", size, err)
			}
			if dstNode != receiver.LocalNode() {
				t.Fatalf("size=%d dst=%x want=%x", size, dstNode, receiver.LocalNode())
			}

			if rawPayloadSize < frameLZ4MinPayloadBytes {
				if frame[7] != 0 {
					t.Fatalf("size=%d rawPayload=%d unexpectedly compressed (flags=%d)", size, rawPayloadSize, frame[7])
				}
				if len(frame) != FrameHeaderBytes+rawPayloadSize {
					t.Fatalf("size=%d uncompressed len=%d want=%d", size, len(frame), FrameHeaderBytes+rawPayloadSize)
				}
			} else {
				if frame[7] != frameFlagLZ4 {
					t.Fatalf("size=%d rawPayload=%d flags=%d want=%d", size, rawPayloadSize, frame[7], frameFlagLZ4)
				}
				if len(frame) >= FrameHeaderBytes+rawPayloadSize {
					t.Fatalf("size=%d wire=%d not strictly smaller than raw=%d", size, len(frame), FrameHeaderBytes+rawPayloadSize)
				}
			}

			// Verify DecodeInbound.
			in, err := receiver.DecodeInbound(identity, frame)
			if err != nil {
				t.Fatalf("size=%d DecodeInbound: %v", size, err)
			}
			if !proto.Equal(in.Message, msg) {
				t.Fatalf("size=%d DecodeInbound message mismatch", size)
			}
			if in.PayloadBytes() != rawPayloadSize {
				t.Fatalf("size=%d PayloadBytes=%d want=%d", size, in.PayloadBytes(), rawPayloadSize)
			}

			// Verify DecodeInboundInto.
			slab.Reset()
			inInto, err := receiver.DecodeInboundInto(identity, frame, &slab)
			if err != nil {
				t.Fatalf("size=%d DecodeInboundInto: %v", size, err)
			}
			if !proto.Equal(inInto.Message, msg) {
				t.Fatalf("size=%d DecodeInboundInto message mismatch", size)
			}
			if inInto.PayloadBytes() != rawPayloadSize {
				t.Fatalf("size=%d Into PayloadBytes=%d want=%d", size, inInto.PayloadBytes(), rawPayloadSize)
			}
		})
	}

	// Verify incompressible payloads >= 512 bytes stay uncompressed.
	for _, size := range []int{512, 1024, 32 << 10, 256 << 10, 1 << 20} {
		msg := lz4TestAppMessage(from, to, lz4TestIncompressibleData(size))
		rawPayloadSize := sizeOrdinaryMessage(msg)
		outbound := raftmember.OutboundMessage{Group: group, From: from, To: to, Message: msg}
		frame, _, err := sender.EncodeOutbound(nil, outbound)
		if err != nil {
			t.Fatalf("incompressible size=%d EncodeOutbound: %v", size, err)
		}
		if frame[7] != 0 {
			t.Fatalf("incompressible size=%d flags=%d want=0", size, frame[7])
		}
		if len(frame) != FrameHeaderBytes+rawPayloadSize {
			t.Fatalf("incompressible size=%d len=%d want=%d", size, len(frame), FrameHeaderBytes+rawPayloadSize)
		}
		in, err := receiver.DecodeInbound(identity, frame)
		if err != nil {
			t.Fatalf("incompressible size=%d DecodeInbound: %v", size, err)
		}
		if !proto.Equal(in.Message, msg) {
			t.Fatalf("incompressible size=%d mismatch", size)
		}
	}

	// Verify optional decompression: receiver still accepts an uncompressed
	// ordinary frame whose payload >= 512 bytes and is compressible.
	msg := lz4TestAppMessage(from, to, lz4TestCompressibleData(4096))
	outbound := raftmember.OutboundMessage{Group: group, From: from, To: to, Message: msg}
	plan, err := sender.preflightOutbound(outbound)
	if err != nil {
		t.Fatal(err)
	}
	uncompressed, err := sender.appendOutbound(nil, outbound, plan)
	if err != nil {
		t.Fatal(err)
	}
	if uncompressed[7] != 0 {
		t.Fatalf("appendOutbound unexpectedly set flags=%d", uncompressed[7])
	}
	in, err := receiver.DecodeInbound(identity, uncompressed)
	if err != nil {
		t.Fatalf("DecodeInbound uncompressed large frame: %v", err)
	}
	if !proto.Equal(in.Message, msg) {
		t.Fatal("uncompressed large frame mismatch")
	}
}

func TestFrameLZ4RejectsCorruptTruncatedAndZipBombs(t *testing.T) {
	group := testGroup(202)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())

	msg := lz4TestAppMessage(from, to, lz4TestCompressibleData(8192))
	outbound := raftmember.OutboundMessage{Group: group, From: from, To: to, Message: msg}
	valid, _, err := sender.EncodeOutbound(nil, outbound)
	if err != nil {
		t.Fatal(err)
	}
	if valid[7] != frameFlagLZ4 {
		t.Fatalf("expected compressed frame, got flags=%d", valid[7])
	}
	validPayload := valid[FrameHeaderBytes:]
	validRawLen := binary.BigEndian.Uint32(validPayload[:frameLZ4HeaderBytes])
	validBlock := validPayload[frameLZ4HeaderBytes:]

	makeRawLenPayload := func(rawLen uint32, block []byte) []byte {
		p := make([]byte, frameLZ4HeaderBytes+len(block))
		binary.BigEndian.PutUint32(p[:frameLZ4HeaderBytes], rawLen)
		copy(p[frameLZ4HeaderBytes:], block)
		return p
	}

	cases := []struct {
		name  string
		frame []byte
		want  error
	}{
		{"empty_lz4_payload", lz4WrapTestFrame(valid, frameFlagLZ4, nil), ErrInvalidFrame},
		{"short_header_1", lz4WrapTestFrame(valid, frameFlagLZ4, []byte{0}), ErrInvalidFrame},
		{"short_header_3", lz4WrapTestFrame(valid, frameFlagLZ4, []byte{0, 0, 1}), ErrInvalidFrame},
		{"header_only_no_block", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(1024, nil)), ErrInvalidFrame},
		{"raw_len_zero", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(0, validBlock)), ErrInvalidFrame},
		{"raw_len_below_threshold", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(frameLZ4MinPayloadBytes-1, validBlock)), ErrInvalidFrame},
		{"bomb_max_plus_1", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(uint32(raftmodel.MaxInboundMessageBytes+1), validBlock)), ErrFrameTooLarge},
		{"bomb_uint32_max", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(math.MaxUint32, validBlock)), ErrFrameTooLarge},
		{"non_shrinking_equal", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(uint32(frameLZ4HeaderBytes+len(validBlock)), validBlock)), ErrInvalidFrame},
		{"non_shrinking_larger", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(validRawLen, make([]byte, validRawLen))), ErrInvalidFrame},
		{"truncated_block", lz4WrapTestFrame(valid, frameFlagLZ4, validPayload[:len(validPayload)-1]), ErrInvalidFrame},
		{"corrupt_block_byte", func() []byte {
			f := bytes.Clone(valid)
			f[len(f)-1] ^= 0xff
			return f
		}(), ErrInvalidFrame},
		{"trailing_byte_after_block", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(validRawLen, append(bytes.Clone(validBlock), 0x00))), ErrInvalidFrame},
		{"trailing_garbage_after_block", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(validRawLen, append(bytes.Clone(validBlock), 0x10, 0xaa))), ErrInvalidFrame},
		{"declared_raw_len_too_small", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(validRawLen-1, validBlock)), ErrInvalidFrame},
		{"declared_raw_len_too_large", lz4WrapTestFrame(valid, frameFlagLZ4, makeRawLenPayload(validRawLen+1, validBlock)), ErrInvalidFrame},
		{"combined_quiescence_and_lz4_flags", func() []byte {
			f := bytes.Clone(valid)
			f[7] = frameFlagQuiescence | frameFlagLZ4
			return f
		}(), ErrUnsupportedFrame},
		{"trailing_frame_byte", append(bytes.Clone(valid), 0), ErrInvalidFrame},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := receiver.DecodeInbound(identity, tc.frame); !errors.Is(err, tc.want) {
				t.Fatalf("DecodeInbound err=%v want=%v", err, tc.want)
			}
			var slab InboundDecodeSlab
			if _, err := receiver.DecodeInboundInto(identity, tc.frame, &slab); !errors.Is(err, tc.want) {
				t.Fatalf("DecodeInboundInto err=%v want=%v", err, tc.want)
			}
		})
	}

	// Authority and ping frames must reject frameFlagLZ4.
	authMsg := readAuthorityFrameMessage(group, raftauthority.MessageGrant, from, to)
	authFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Authority: &authMsg,
	})
	if err != nil {
		t.Fatal(err)
	}
	authFrame[7] = frameFlagLZ4
	if _, err := receiver.DecodeInbound(identity, authFrame); !errors.Is(err, ErrUnsupportedFrame) {
		t.Fatalf("authority with frameFlagLZ4 err=%v want=ErrUnsupportedFrame", err)
	}
	pingFrame, err := AppendPing(nil, 42)
	if err != nil {
		t.Fatal(err)
	}
	pingFrame[7] = frameFlagLZ4
	if _, err := receiver.DecodeInbound(identity, pingFrame); !errors.Is(err, ErrUnsupportedFrame) {
		t.Fatalf("ping with frameFlagLZ4 err=%v want=ErrUnsupportedFrame", err)
	}
}

func TestFrameLZ4ZeroAllocsWarmAndBoundedSlab(t *testing.T) {
	group := testGroup(203)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())

	msg := lz4TestAppMessage(from, to, lz4TestCompressibleData(32<<10))
	outbound := raftmember.OutboundMessage{Group: group, From: from, To: to, Message: msg}
	frame, _, err := sender.EncodeOutbound(nil, outbound)
	if err != nil {
		t.Fatal(err)
	}
	if frame[7] != frameFlagLZ4 {
		t.Fatalf("expected compressed frame, got flags=%d", frame[7])
	}

	var slab InboundDecodeSlab
	if _, err := receiver.DecodeInboundInto(identity, frame, &slab); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		var decErr error
		allocationInboundSink, decErr = receiver.DecodeInboundInto(identity, frame, &slab)
		if decErr != nil {
			panic(decErr)
		}
	}); allocs != 0 {
		t.Fatalf("DecodeInboundInto LZ4 32KiB allocs/op = %.1f, want 0", allocs)
	}

	// Verify oversized LZ4 frame releases slab.lz4Scratch.
	bigMsg := lz4TestAppMessage(from, to, lz4TestCompressibleData(256<<10))
	bigFrame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, Message: bigMsg,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := receiver.DecodeInboundInto(identity, bigFrame, &slab); err != nil {
		t.Fatal(err)
	}
	if cap(slab.lz4Scratch) > maxRetainedSlabDataBytes {
		t.Fatalf("slab.lz4Scratch cap=%d exceeded max=%d after oversized decode", cap(slab.lz4Scratch), maxRetainedSlabDataBytes)
	}

	// Verify worker-owned compressor path in buildPeerBatch allocates 0 warm.
	fixture := newTransportTestFixture(t)
	conn := newTransportBenchmarkConnection(fixture.registry, fixture.remote[0].Node)
	dialer := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		return conn, nil
	})
	tr, err := NewOrdinaryTransport(transportTestOptions(fixture, dialer))
	if err != nil {
		t.Fatal(err)
	}
	tr.state.Store(transportRunning)
	peer := tr.lookupPeer(fixture.remote[0].Node)
	trOutbound := raftmember.OutboundMessage{
		Group: fixture.group, From: fixture.local.MemberID, To: fixture.remote[0].MemberID,
		Message: lz4TestAppMessage(fixture.local.MemberID, fixture.remote[0].MemberID, lz4TestCompressibleData(32<<10)),
	}
	// Warm frame cache, writeBuffer, and peer.lz4Comp.
	if err := tr.Send(trOutbound); err != nil {
		t.Fatal(err)
	}
	batch, frames := tr.buildPeerBatch(peer)
	if frames != 1 || batch[StreamRecordHeaderBytes+7] != frameFlagLZ4 {
		t.Fatalf("expected compressed singleton batch, frames=%d flags=%d", frames, batch[StreamRecordHeaderBytes+7])
	}
	tr.releasePeerBatch(peer)
	tr.commitPeerBatch(peer, frames)

	if allocs := testing.AllocsPerRun(500, func() {
		if sendErr := tr.Send(trOutbound); sendErr != nil {
			panic(sendErr)
		}
		b, n := tr.buildPeerBatch(peer)
		if n != 1 || b[StreamRecordHeaderBytes+7] != frameFlagLZ4 {
			panic("expected compressed batch")
		}
		tr.releasePeerBatch(peer)
		tr.commitPeerBatch(peer, n)
	}); allocs != 0 {
		t.Fatalf("warm Send+buildPeerBatch LZ4 32KiB allocs/op = %.1f, want 0", allocs)
	}
}

type recordingPeerConn struct {
	net.Conn
	identity PeerIdentity
	onWrite  func([]byte)
}

func (c *recordingPeerConn) PeerIdentity() PeerIdentity { return c.identity }
func (c *recordingPeerConn) PeerKeyDigest() [32]byte    { return [32]byte{} }
func (c *recordingPeerConn) TrafficClass() TrafficClass { return TrafficOrdinary }
func (c *recordingPeerConn) Write(p []byte) (int, error) {
	if c.onWrite != nil {
		c.onWrite(p)
	}
	return c.Conn.Write(p)
}

func TestOrdinaryTransportLZ4StreamRoundTripAndConcurrentPeers(t *testing.T) {
	group := testGroup(204)
	const numSenders = 4
	members := make([]Member, 0, numSenders+1)
	receiverNode := testNode(1)
	members = append(members, Member{
		Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: receiverNode, Role: MemberVoter,
	})
	senderNodes := make([]NodeID, numSenders)
	for i := range numSenders {
		n := testNode(byte(i + 2))
		senderNodes[i] = n
		members = append(members, Member{
			Group: group, ReplicaSetVersion: 1, MemberID: uint64(i + 2), Node: n, Role: MemberVoter,
		})
	}
	limits := Limits{MaxGroups: 1, MaxMembers: len(members)}
	receiverReg, err := NewStaticRegistry(receiverNode, members, limits)
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu       sync.Mutex
		received = make(map[uint64][]*pb.Message)
	)
	receiver, err := NewOrdinaryReceiver(OrdinaryReceiverOptions{
		Registry:     receiverReg,
		ReadDeadline: func() time.Time { return time.Now().Add(5 * time.Second) },
		Handle: func(_ context.Context, in Inbound) error {
			if in.Ping != 0 {
				return nil
			}
			mu.Lock()
			received[in.From] = append(received[in.From], in.Message)
			mu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	var sawCompressed, sawUncompressed, sawHeartbeat bool
	var wireMu sync.Mutex

	for i := range numSenders {
		senderNode := senderNodes[i]
		senderID := uint64(i + 2)
		senderReg, err := NewStaticRegistry(senderNode, members, limits)
		if err != nil {
			t.Fatal(err)
		}
		clientRaw, serverRaw := net.Pipe()
		clientConn := &recordingPeerConn{
			Conn:     clientRaw,
			identity: PeerIdentity{Node: receiverNode, TrustDomain: receiverReg.TrustDomain()},
			onWrite: func(p []byte) {
				wireMu.Lock()
				for off := 0; off+StreamRecordHeaderBytes+FrameHeaderBytes <= len(p); {
					frameLen := int(binary.BigEndian.Uint32(p[off : off+StreamRecordHeaderBytes]))
					if frameLen < FrameHeaderBytes || off+StreamRecordHeaderBytes+frameLen > len(p) {
						break
					}
					kind := p[off+StreamRecordHeaderBytes+6]
					flags := p[off+StreamRecordHeaderBytes+7]
					if kind == frameKindOrdinary {
						switch flags {
						case frameFlagLZ4:
							sawCompressed = true
						case 0:
							if frameLen-FrameHeaderBytes >= frameLZ4MinPayloadBytes {
								sawUncompressed = true
							} else {
								sawHeartbeat = true
							}
						}
					}
					off += StreamRecordHeaderBytes + frameLen
				}
				wireMu.Unlock()
			},
		}
		serverConn := &recordingPeerConn{
			Conn:     serverRaw,
			identity: testPeerIdentity(receiverReg, senderNode),
		}

		wg.Go(func() {
			if err := receiver.Serve(ctx, serverConn); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.EOF) {
				t.Errorf("receiver Serve sender=%d: %v", senderID, err)
			}
		})

		dialer := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
			return clientConn, nil
		})
		tr, err := NewOrdinaryTransport(OrdinaryTransportOptions{
			BootIncarnation: testBootIncarnation,
			Registry:        senderReg,
			Peers:           []NodeID{receiverNode},
			Dialer:          dialer,
			Queue: QueueLimits{
				PerPeerFrames: 32, PerPeerBytes: 8 << 20,
				GlobalFrames: 32, GlobalBytes: 8 << 20,
			},
			Coalesce: CoalesceLimits{
				MaxFrames: 8, MaxBytes: 4 << 20,
				RetainedBytes: DefaultRetainedFrameBytes,
			},
			Wait:              WaitWithTimer,
			Backoff:           func(uint32) time.Duration { return time.Millisecond },
			MaxReconnectDelay: 10 * time.Millisecond,
			WriteDeadline:     func() time.Time { return time.Now().Add(5 * time.Second) },
		})
		if err != nil {
			t.Fatal(err)
		}
		runDone := make(chan error, 1)
		go func() { runDone <- tr.Run(ctx) }()
		<-tr.Started()

		want := []*pb.Message{
			frameTestMessage(pb.MsgHeartbeat, senderID, 1),
			lz4TestAppMessage(senderID, 1, lz4TestCompressibleData(512)),
			lz4TestAppMessage(senderID, 1, lz4TestIncompressibleData(4096)),
			lz4TestAppMessage(senderID, 1, lz4TestCompressibleData(32<<10)),
			lz4TestAppMessage(senderID, 1, lz4TestCompressibleData(128<<10)),
			frameTestMessage(pb.MsgHeartbeat, senderID, 1),
		}
		wg.Go(func() {
			defer func() {
				_ = tr.Close()
				<-runDone
				_ = clientRaw.Close()
			}()
			for _, m := range want {
				if err := tr.Send(raftmember.OutboundMessage{
					Group: group, From: senderID, To: 1, Message: m,
				}); err != nil {
					t.Errorf("sender=%d Send: %v", senderID, err)
					return
				}
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				mu.Lock()
				got := len(received[senderID])
				mu.Unlock()
				if got == len(want) {
					break
				}
				if time.Now().After(deadline) {
					t.Errorf("sender=%d timed out got=%d want=%d", senderID, got, len(want))
					return
				}
				time.Sleep(time.Millisecond)
			}
			mu.Lock()
			gotMsgs := received[senderID]
			mu.Unlock()
			for idx, w := range want {
				if !proto.Equal(gotMsgs[idx], w) {
					t.Errorf("sender=%d msg[%d] mismatch", senderID, idx)
				}
			}
		})
	}
	wg.Wait()
	cancel()

	wireMu.Lock()
	defer wireMu.Unlock()
	if !sawCompressed || !sawUncompressed || !sawHeartbeat {
		t.Fatalf("expected mixed wire frames: compressed=%t uncompressed_large=%t small=%t",
			sawCompressed, sawUncompressed, sawHeartbeat)
	}
}

func BenchmarkRaftTransportFrameLZ4Compression(b *testing.B) {
	group := testGroup(205)
	sender, receiver, from, to := frameTestRegistries(b, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())

	cases := []struct {
		name string
		data []byte
	}{
		{"Compressible_512B", lz4TestCompressibleData(512)},
		{"Compressible_4KiB", lz4TestCompressibleData(4 << 10)},
		{"Compressible_32KiB", lz4TestCompressibleData(32 << 10)},
		{"Compressible_256KiB", lz4TestCompressibleData(256 << 10)},
		{"Compressible_1MiB", lz4TestCompressibleData(1 << 20)},
		{"Incompressible_32KiB", lz4TestIncompressibleData(32 << 10)},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			msg := lz4TestAppMessage(from, to, tc.data)
			outbound := raftmember.OutboundMessage{Group: group, From: from, To: to, Message: msg}
			rawFrameSize := FrameHeaderBytes + sizeOrdinaryMessage(msg)
			var comp lz4.Compressor
			compPtr := &comp
			rawBuf := make([]byte, 0, rawFrameSize)
			plan, err := sender.preflightOutbound(outbound)
			if err != nil {
				b.Fatal(err)
			}
			rawBuf, err = sender.appendOutbound(rawBuf, outbound, plan)
			if err != nil {
				b.Fatal(err)
			}
			recordBuf := make([]byte, StreamRecordHeaderBytes+len(rawBuf))
			wireLen, _ := appendOrdinaryRecord(&compPtr, recordBuf, rawBuf, false)
			wireFrameSize := wireLen - StreamRecordHeaderBytes

			var slab InboundDecodeSlab
			if _, err := receiver.DecodeInboundInto(identity, recordBuf[StreamRecordHeaderBytes:wireLen], &slab); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.SetBytes(int64(rawFrameSize))
			b.ResetTimer()
			for b.Loop() {
				n, _ := appendOrdinaryRecord(&compPtr, recordBuf, rawBuf, false)
				if _, err := receiver.DecodeInboundInto(identity, recordBuf[StreamRecordHeaderBytes:n], &slab); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(rawFrameSize), "raw_B")
			b.ReportMetric(float64(wireFrameSize), "wire_B")
			b.ReportMetric(100.0*(1.0-float64(wireFrameSize)/float64(rawFrameSize)), "%saved")
		})
	}
}
