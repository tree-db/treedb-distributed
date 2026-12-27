package tcp

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestFrameEncodeDecodeCorruptionAndBounds(t *testing.T) {
	msg := &raftpb.Message{
		Type:  raftpb.MsgApp.Enum(),
		From:  proto.Uint64(1),
		To:    proto.Uint64(2),
		Term:  proto.Uint64(7),
		Index: proto.Uint64(42),
	}
	raw, err := encodeFrame("p1/e2", msg, DefaultMaxFrameBytes)
	if err != nil {
		t.Fatalf("encodeFrame: %v", err)
	}

	gotGroup, gotMsg, err := readFrame(bytes.NewReader(raw), DefaultMaxFrameBytes)
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if gotGroup != "p1/e2" || gotMsg.GetFrom() != 1 || gotMsg.GetTo() != 2 || gotMsg.GetTerm() != 7 || gotMsg.GetIndex() != 42 {
		t.Fatalf("decoded mismatch: group=%q msg=%+v", gotGroup, gotMsg)
	}

	// Corrupt payload byte -> ErrCorruptFrame.
	corrupt := append([]byte(nil), raw...)
	corrupt[wireHeaderBytes+1] ^= 0xff
	if _, _, err := readFrame(bytes.NewReader(corrupt), DefaultMaxFrameBytes); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("readFrame(corrupt) err=%v, want ErrCorruptFrame", err)
	}

	// Oversized payload limit -> ErrFrameTooLarge before allocating body.
	if _, _, err := readFrame(bytes.NewReader(raw), 4); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("readFrame(oversized) err=%v, want ErrFrameTooLarge", err)
	}

	// Oversized groupKey -> ErrFrameTooLarge.
	if _, err := encodeFrame(strings.Repeat("a", MaxGroupKeyBytes+1), msg, DefaultMaxFrameBytes); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("encodeFrame(oversized groupKey) err=%v, want ErrFrameTooLarge", err)
	}
}

func TestEncodeFramePooledAndReadScratch_NoAliasingAndPoolCap(t *testing.T) {
	// 1. Pooled small/medium/large frames + oversized frame (> 64 KiB, must NOT be pooled).
	sizes := []struct {
		payload    int
		wantPooled bool
	}{
		{payload: 64, wantPooled: true},
		{payload: 4096, wantPooled: true},
		{payload: 32768, wantPooled: true},
		{payload: maxPooledFrameBytes + 4096, wantPooled: false},
	}
	var scratch []byte
	var lastKey string
	for i, tc := range sizes {
		msg := benchmarkSampleRaftMessage(tc.payload)
		msg.Context = bytes.Repeat([]byte{byte('A' + i)}, 32)
		frame, err := encodeFramePooled("p1/e2", msg, DefaultMaxFrameBytes)
		if err != nil {
			t.Fatalf("encodeFramePooled(%d): %v", tc.payload, err)
		}
		if gotPooled := frame.pool != nil; gotPooled != tc.wantPooled {
			frame.release()
			t.Fatalf("payload=%d pooled=%v, want %v", tc.payload, gotPooled, tc.wantPooled)
		}
		gotKey, gotMsg, err := readFrameWithScratch(bytes.NewReader(frame.data), DefaultMaxFrameBytes, &scratch, &lastKey)
		frame.release()
		if err != nil {
			t.Fatalf("readFrameWithScratch(%d): %v", tc.payload, err)
		}
		if gotKey != "p1/e2" || len(gotMsg.GetEntries()) != 1 || len(gotMsg.GetEntries()[0].GetData()) != tc.payload {
			t.Fatalf("decoded mismatch for payload=%d: key=%q entries=%d", tc.payload, gotKey, len(gotMsg.GetEntries()))
		}
		if tc.wantPooled && cap(scratch) > maxPooledFrameBytes {
			t.Fatalf("scratch cap %d exceeded maxPooledFrameBytes %d", cap(scratch), maxPooledFrameBytes)
		}
	}

	// 2. Verify readFrameWithScratch never aliases previously decoded raftpb.Message slices.
	msg1 := benchmarkSampleRaftMessage(256)
	msg1.Context = bytes.Repeat([]byte("1"), 64)
	msg1.Entries[0].Data = bytes.Repeat([]byte("a"), 256)
	msg2 := benchmarkSampleRaftMessage(256)
	msg2.Context = bytes.Repeat([]byte("2"), 64)
	msg2.Entries[0].Data = bytes.Repeat([]byte("b"), 256)

	raw1, err := encodeFrame("p1/e2", msg1, DefaultMaxFrameBytes)
	if err != nil {
		t.Fatalf("encodeFrame(msg1): %v", err)
	}
	raw2, err := encodeFrame("p1/e2", msg2, DefaultMaxFrameBytes)
	if err != nil {
		t.Fatalf("encodeFrame(msg2): %v", err)
	}

	var sharedScratch []byte
	var cachedKey string
	k1, dec1, err := readFrameWithScratch(bytes.NewReader(raw1), DefaultMaxFrameBytes, &sharedScratch, &cachedKey)
	if err != nil {
		t.Fatalf("readFrameWithScratch(1): %v", err)
	}
	k2, dec2, err := readFrameWithScratch(bytes.NewReader(raw2), DefaultMaxFrameBytes, &sharedScratch, &cachedKey)
	if err != nil {
		t.Fatalf("readFrameWithScratch(2): %v", err)
	}
	if k1 != "p1/e2" || k2 != "p1/e2" {
		t.Fatalf("unexpected keys %q %q", k1, k2)
	}
	if !bytes.Equal(dec1.GetContext(), bytes.Repeat([]byte("1"), 64)) || !bytes.Equal(dec1.GetEntries()[0].GetData(), bytes.Repeat([]byte("a"), 256)) {
		t.Fatalf("dec1 was corrupted by subsequent readFrameWithScratch!")
	}
	if !bytes.Equal(dec2.GetContext(), bytes.Repeat([]byte("2"), 64)) || !bytes.Equal(dec2.GetEntries()[0].GetData(), bytes.Repeat([]byte("b"), 256)) {
		t.Fatalf("dec2 mismatch")
	}
}

func TestReadFrameWithState_FastUnmarshalParityNoAliasingAndRaceSafety(t *testing.T) {
	cases := []struct {
		name string
		key  string
		msg  *raftpb.Message
	}{
		{
			name: "heartbeat",
			key:  "range-1/e1",
			msg: &raftpb.Message{
				Type:    raftpb.MsgHeartbeat.Enum(),
				From:    proto.Uint64(1),
				To:      proto.Uint64(2),
				Term:    proto.Uint64(9),
				Commit:  proto.Uint64(1234),
				Context: []byte("hb-ctx"),
			},
		},
		{
			name: "multi-entry-app",
			key:  "range-2/e1",
			msg: &raftpb.Message{
				Type:    raftpb.MsgApp.Enum(),
				From:    proto.Uint64(1),
				To:      proto.Uint64(3),
				Term:    proto.Uint64(12),
				LogTerm: proto.Uint64(11),
				Index:   proto.Uint64(500),
				Commit:  proto.Uint64(499),
				Entries: []*raftpb.Entry{
					{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(12), Index: proto.Uint64(501), Data: []byte("alpha")},
					{Type: raftpb.EntryConfChangeV2.Enum(), Term: proto.Uint64(12), Index: proto.Uint64(502), Data: []byte{}},
					{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(12), Index: proto.Uint64(503), Data: bytes.Repeat([]byte("Z"), 4096)},
				},
			},
		},
		{
			name: "reject-vote-empty-ctx",
			key:  "range-3/e1",
			msg: &raftpb.Message{
				Type:       raftpb.MsgAppResp.Enum(),
				From:       proto.Uint64(2),
				To:         proto.Uint64(1),
				Term:       proto.Uint64(12),
				Index:      proto.Uint64(400),
				Reject:     proto.Bool(true),
				RejectHint: proto.Uint64(350),
				Vote:       proto.Uint64(1),
				Context:    []byte{},
			},
		},
		{
			name: "snapshot-fallback",
			key:  "range-4/e1",
			msg: &raftpb.Message{
				Type: raftpb.MsgSnap.Enum(),
				From: proto.Uint64(1),
				To:   proto.Uint64(2),
				Term: proto.Uint64(12),
				Snapshot: &raftpb.Snapshot{
					Data: []byte("snap-payload"),
					Metadata: &raftpb.SnapshotMetadata{
						Index: proto.Uint64(999),
						Term:  proto.Uint64(12),
					},
				},
			},
		},
		{
			name: "large-pooled-decode-96KiB",
			key:  "range-5/e1",
			msg:  benchmarkSampleRaftMessage(96 << 10),
		},
	}

	var st frameReadState
	decoded := make([]*raftpb.Message, 0, len(cases))
	for _, tc := range cases {
		raw, err := encodeFrame(tc.key, tc.msg, DefaultMaxFrameBytes)
		if err != nil {
			t.Fatalf("%s encodeFrame: %v", tc.name, err)
		}
		gotKey, gotMsg, err := readFrameWithState(bytes.NewReader(raw), DefaultMaxFrameBytes, &st)
		if err != nil {
			t.Fatalf("%s readFrameWithState: %v", tc.name, err)
		}
		if gotKey != tc.key {
			t.Fatalf("%s key=%q want %q", tc.name, gotKey, tc.key)
		}
		if !proto.Equal(gotMsg, tc.msg) {
			t.Fatalf("%s proto mismatch:\ngot:  %v\nwant: %v", tc.name, gotMsg, tc.msg)
		}
		decoded = append(decoded, gotMsg)
	}

	// Verify earlier decoded messages were NOT aliased/corrupted by later reads
	// AND verify appending to entry[0].Data does not overwrite entry[2].Data.
	for i, tc := range cases {
		if !proto.Equal(decoded[i], tc.msg) {
			t.Fatalf("case %s mutated after subsequent reads!", tc.name)
		}
	}
	multi := decoded[1]
	_ = append(multi.Entries[0].Data, []byte("MUTATE-OVERFLOW")...)
	if !bytes.Equal(multi.Entries[2].Data, bytes.Repeat([]byte("Z"), 4096)) {
		t.Fatalf("appending to Entries[0].Data corrupted Entries[2].Data!")
	}

	// Concurrent large-frame decode pool race test.
	largeRaw1, _ := encodeFrame("r1/e1", benchmarkSampleRaftMessage(96<<10), DefaultMaxFrameBytes)
	largeRaw2, _ := encodeFrame("r2/e1", &raftpb.Message{
		Type:  raftpb.MsgApp.Enum(),
		From:  proto.Uint64(2),
		To:    proto.Uint64(1),
		Term:  proto.Uint64(8),
		Index: proto.Uint64(99),
		Entries: []*raftpb.Entry{
			{Term: proto.Uint64(8), Index: proto.Uint64(100), Type: raftpb.EntryNormal.Enum(), Data: bytes.Repeat([]byte("Y"), 96<<10)},
		},
	}, DefaultMaxFrameBytes)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var localSt frameReadState
			raw := largeRaw1
			wantByte := byte('x')
			if id%2 == 1 {
				raw = largeRaw2
				wantByte = byte('Y')
			}
			for iter := 0; iter < 50; iter++ {
				_, m, err := readFrameWithState(bytes.NewReader(raw), DefaultMaxFrameBytes, &localSt)
				if err != nil {
					t.Errorf("concurrent readFrameWithState: %v", err)
					return
				}
				d := m.GetEntries()[0].GetData()
				if len(d) != 96<<10 || d[0] != wantByte || d[len(d)-1] != wantByte {
					t.Errorf("concurrent large frame corrupted: len=%d first=%x last=%x want=%x", len(d), d[0], d[len(d)-1], wantByte)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestFastRaftMarshalParityAndFallbacks(t *testing.T) {
	unknownBytes := protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 123456)

	msgWithUnknown := &raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(),
		From: proto.Uint64(1),
		To:   proto.Uint64(2),
		Term: proto.Uint64(5),
	}
	msgWithUnknown.ProtoReflect().SetUnknown(unknownBytes)

	entryWithUnknown := &raftpb.Entry{
		Type:  raftpb.EntryNormal.Enum(),
		Term:  proto.Uint64(5),
		Index: proto.Uint64(10),
		Data:  []byte("ok"),
	}
	entryWithUnknown.ProtoReflect().SetUnknown(unknownBytes)
	msgWithEntryUnknown := &raftpb.Message{
		Type:    raftpb.MsgApp.Enum(),
		From:    proto.Uint64(1),
		To:      proto.Uint64(2),
		Term:    proto.Uint64(5),
		Entries: []*raftpb.Entry{entryWithUnknown},
	}

	// Nil message returns (0, false) / (nil, false).
	if sz, ok := sizeRaftMessageFast(nil); ok || sz != 0 {
		t.Fatalf("sizeRaftMessageFast(nil) = (%d, %v), want (0, false)", sz, ok)
	}
	if b, ok := marshalRaftMessageFast(nil, nil); ok || b != nil {
		t.Fatalf("marshalRaftMessageFast(nil, nil) = (%x, %v), want (nil, false)", b, ok)
	}

	allFieldsZero := &raftpb.Message{
		Type:       raftpb.MsgHup.Enum(),
		To:         proto.Uint64(0),
		From:       proto.Uint64(0),
		Term:       proto.Uint64(0),
		LogTerm:    proto.Uint64(0),
		Index:      proto.Uint64(0),
		Commit:     proto.Uint64(0),
		Reject:     proto.Bool(false),
		RejectHint: proto.Uint64(0),
		Context:    []byte{},
		Vote:       proto.Uint64(0),
		Entries: []*raftpb.Entry{
			{
				Type:  raftpb.EntryNormal.Enum(),
				Term:  proto.Uint64(0),
				Index: proto.Uint64(0),
				Data:  []byte{},
			},
		},
	}

	allFieldsMax := &raftpb.Message{
		Type:       raftpb.MsgAppResp.Enum(),
		To:         proto.Uint64(^uint64(0)),
		From:       proto.Uint64(1<<62 | 7),
		Term:       proto.Uint64(1<<40 | 3),
		LogTerm:    proto.Uint64(1<<32 | 9),
		Index:      proto.Uint64(1<<28 | 5),
		Commit:     proto.Uint64(1<<20 | 1),
		Reject:     proto.Bool(true),
		RejectHint: proto.Uint64(1<<16 | 42),
		Context:    []byte("all-fields-context"),
		Vote:       proto.Uint64(999999999999),
		Entries: []*raftpb.Entry{
			{},
			{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(1), Index: proto.Uint64(2), Data: nil},
			{Type: raftpb.EntryConfChange.Enum(), Term: proto.Uint64(2), Index: proto.Uint64(3), Data: []byte{}},
			{Type: raftpb.EntryConfChangeV2.Enum(), Term: proto.Uint64(3), Index: proto.Uint64(4), Data: bytes.Repeat([]byte("D"), 512)},
		},
	}

	type testCase struct {
		name     string
		msg      *raftpb.Message
		wantFast bool
	}

	cases := []testCase{
		{name: "empty-message", msg: &raftpb.Message{}, wantFast: true},
		{name: "all-fields-zero-proto2-presence", msg: allFieldsZero, wantFast: true},
		{name: "all-fields-max-and-mixed-entries", msg: allFieldsMax, wantFast: true},
		{
			name: "nil-context-vs-empty-entry-data",
			msg: &raftpb.Message{
				Type:    raftpb.MsgApp.Enum(),
				From:    proto.Uint64(1),
				To:      proto.Uint64(2),
				Term:    proto.Uint64(7),
				LogTerm: proto.Uint64(6),
				Index:   proto.Uint64(100),
				Commit:  proto.Uint64(99),
				Context: nil,
				Entries: []*raftpb.Entry{
					{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(7), Index: proto.Uint64(101), Data: nil},
					{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(7), Index: proto.Uint64(102), Data: []byte{}},
					{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(7), Index: proto.Uint64(103), Data: []byte("non-empty")},
				},
			},
			wantFast: true,
		},
		{
			name: "empty-non-nil-context",
			msg: &raftpb.Message{
				Type:    raftpb.MsgReadIndex.Enum(),
				From:    proto.Uint64(3),
				To:      proto.Uint64(1),
				Term:    proto.Uint64(8),
				Context: []byte{},
			},
			wantFast: true,
		},
		{
			name: "fallback-snapshot",
			msg: &raftpb.Message{
				Type: raftpb.MsgSnap.Enum(),
				From: proto.Uint64(1),
				To:   proto.Uint64(2),
				Term: proto.Uint64(12),
				Snapshot: &raftpb.Snapshot{
					Data: []byte("snap-bytes"),
					Metadata: &raftpb.SnapshotMetadata{
						Index: proto.Uint64(500),
						Term:  proto.Uint64(12),
					},
				},
			},
			wantFast: false,
		},
		{
			name: "fallback-empty-non-nil-snapshot",
			msg: &raftpb.Message{
				Type:     raftpb.MsgHeartbeat.Enum(),
				From:     proto.Uint64(1),
				To:       proto.Uint64(2),
				Term:     proto.Uint64(12),
				Snapshot: &raftpb.Snapshot{},
			},
			wantFast: false,
		},
		{
			name: "fallback-responses",
			msg: &raftpb.Message{
				Type: raftpb.MsgStorageAppend.Enum(),
				From: proto.Uint64(1),
				To:   proto.Uint64(1),
				Term: proto.Uint64(12),
				Responses: []*raftpb.Message{
					{Type: raftpb.MsgStorageAppendResp.Enum(), From: proto.Uint64(1), To: proto.Uint64(1), Term: proto.Uint64(12)},
				},
			},
			wantFast: false,
		},
		{
			name: "fallback-nil-entry",
			msg: &raftpb.Message{
				Type: raftpb.MsgApp.Enum(),
				From: proto.Uint64(1),
				To:   proto.Uint64(2),
				Term: proto.Uint64(12),
				Entries: []*raftpb.Entry{
					{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(12), Index: proto.Uint64(1), Data: []byte("a")},
					nil,
				},
			},
			wantFast: false,
		},
		{
			name:     "fallback-msg-unknown-fields",
			msg:      msgWithUnknown,
			wantFast: false,
		},
		{
			name:     "fallback-entry-unknown-fields",
			msg:      msgWithEntryUnknown,
			wantFast: false,
		},
	}

	// Cover all common Raft MessageTypes on the fast path.
	commonTypes := []raftpb.MessageType{
		raftpb.MsgHup,
		raftpb.MsgBeat,
		raftpb.MsgProp,
		raftpb.MsgApp,
		raftpb.MsgAppResp,
		raftpb.MsgVote,
		raftpb.MsgVoteResp,
		raftpb.MsgHeartbeat,
		raftpb.MsgHeartbeatResp,
		raftpb.MsgUnreachable,
		raftpb.MsgSnapStatus,
		raftpb.MsgCheckQuorum,
		raftpb.MsgTransferLeader,
		raftpb.MsgTimeoutNow,
		raftpb.MsgReadIndex,
		raftpb.MsgReadIndexResp,
		raftpb.MsgPreVote,
		raftpb.MsgPreVoteResp,
		raftpb.MsgForgetLeader,
	}
	for _, mt := range commonTypes {
		mtCopy := mt
		cases = append(cases, testCase{
			name: "type-" + mt.String(),
			msg: &raftpb.Message{
				Type:       &mtCopy,
				From:       proto.Uint64(1),
				To:         proto.Uint64(2),
				Term:       proto.Uint64(15),
				LogTerm:    proto.Uint64(14),
				Index:      proto.Uint64(200),
				Commit:     proto.Uint64(199),
				Reject:     proto.Bool(mt == raftpb.MsgAppResp || mt == raftpb.MsgVoteResp),
				RejectHint: proto.Uint64(150),
				Context:    []byte("ctx-" + mt.String()),
				Vote:       proto.Uint64(1),
			},
			wantFast: true,
		})
	}

	const groupKey = "parity/e1"
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantBytes, err := proto.Marshal(tc.msg)
			if err != nil {
				t.Fatalf("proto.Marshal: %v", err)
			}
			wantSize := proto.Size(tc.msg)
			if wantSize != len(wantBytes) {
				t.Fatalf("proto.Size=%d != len(proto.Marshal)=%d", wantSize, len(wantBytes))
			}

			gotSize, fastSizeOK := sizeRaftMessageFast(tc.msg)
			if fastSizeOK != tc.wantFast {
				t.Fatalf("sizeRaftMessageFast ok=%v, want %v", fastSizeOK, tc.wantFast)
			}
			gotFastBytes, fastMarshalOK := marshalRaftMessageFast(nil, tc.msg)
			if fastMarshalOK != tc.wantFast {
				t.Fatalf("marshalRaftMessageFast ok=%v, want %v", fastMarshalOK, tc.wantFast)
			}
			if tc.wantFast {
				if gotSize != wantSize {
					t.Fatalf("sizeRaftMessageFast=%d, want %d", gotSize, wantSize)
				}
				if !bytes.Equal(gotFastBytes, wantBytes) {
					t.Fatalf("marshalRaftMessageFast bytes mismatch:\ngot:  %x\nwant: %x", gotFastBytes, wantBytes)
				}
			} else if gotFastBytes != nil {
				t.Fatalf("marshalRaftMessageFast fallback returned non-nil slice: %x", gotFastBytes)
			}

			// Verify encodeFrame produces exact byte-for-byte protobuf payload parity
			// and round-trips cleanly through readFrame.
			frame, err := encodeFrame(groupKey, tc.msg, DefaultMaxFrameBytes)
			if err != nil {
				t.Fatalf("encodeFrame: %v", err)
			}
			payloadStart := wireHeaderBytes + len(groupKey)
			payloadEnd := len(frame) - wireChecksumBytes
			gotPayload := frame[payloadStart:payloadEnd]
			if !bytes.Equal(gotPayload, wantBytes) {
				t.Fatalf("encodeFrame payload mismatch:\ngot:  %x\nwant: %x", gotPayload, wantBytes)
			}

			gotKey, decoded, err := readFrame(bytes.NewReader(frame), DefaultMaxFrameBytes)
			if err != nil {
				t.Fatalf("readFrame: %v", err)
			}
			if gotKey != groupKey {
				t.Fatalf("readFrame groupKey=%q, want %q", gotKey, groupKey)
			}
			if !proto.Equal(decoded, tc.msg) {
				t.Fatalf("round-trip proto mismatch:\ngot:  %v\nwant: %v", decoded, tc.msg)
			}
		})
	}
}

func TestValidateP2PKeyRejectsTraversalAndControlChars(t *testing.T) {
	bad := []string{
		"",
		"/leading",
		"a/../b",
		"../etc/passwd",
		"a/./b",
		"a//b",
		"a\\b",
		"a\x00b",
		"a\nb",
	}
	for _, k := range bad {
		if _, err := validateP2PKey(k); err == nil {
			t.Fatalf("validateP2PKey(%q) unexpectedly succeeded", k)
		}
	}
	if got, err := validateP2PKey("nos3/p1/snapshots/cut-1/meta.tar.zst"); err != nil || got != "nos3/p1/snapshots/cut-1/meta.tar.zst" {
		t.Fatalf("validateP2PKey(valid) = %q, %v", got, err)
	}
}

func benchmarkSampleRaftMessage(payloadBytes int) *raftpb.Message {
	payload := bytes.Repeat([]byte("x"), payloadBytes)
	return &raftpb.Message{
		Type:    raftpb.MsgApp.Enum(),
		From:    proto.Uint64(1),
		To:      proto.Uint64(2),
		Term:    proto.Uint64(7),
		Index:   proto.Uint64(42),
		LogTerm: proto.Uint64(7),
		Commit:  proto.Uint64(41),
		Entries: []*raftpb.Entry{
			{
				Term:  proto.Uint64(7),
				Index: proto.Uint64(43),
				Type:  raftpb.EntryNormal.Enum(),
				Data:  payload,
			},
		},
	}
}

func BenchmarkEncodeFrame(b *testing.B) {
	for _, payloadBytes := range []int{64, 1024, 16384} {
		msg := benchmarkSampleRaftMessage(payloadBytes)
		b.Run(fmt.Sprintf("payload=%d", payloadBytes), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(payloadBytes))
			for i := 0; i < b.N; i++ {
				buf, err := encodeFrame("p1/e2", msg, DefaultMaxFrameBytes)
				if err != nil {
					b.Fatalf("encodeFrame: %v", err)
				}
				if len(buf) == 0 {
					b.Fatal("empty frame")
				}
			}
		})
	}
}

func BenchmarkReadFrame(b *testing.B) {
	for _, payloadBytes := range []int{64, 1024, 16384} {
		msg := benchmarkSampleRaftMessage(payloadBytes)
		raw, err := encodeFrame("p1/e2", msg, DefaultMaxFrameBytes)
		if err != nil {
			b.Fatalf("encodeFrame: %v", err)
		}
		b.Run(fmt.Sprintf("payload=%d", payloadBytes), func(b *testing.B) {
			var rd bytes.Reader
			b.ReportAllocs()
			b.SetBytes(int64(payloadBytes))
			for i := 0; i < b.N; i++ {
				rd.Reset(raw)
				_, got, err := readFrame(&rd, DefaultMaxFrameBytes)
				if err != nil {
					b.Fatalf("readFrame: %v", err)
				}
				if got.GetIndex() != 42 {
					b.Fatalf("unexpected index %d", got.GetIndex())
				}
			}
		})
	}
}

func BenchmarkEncodeFramePooled(b *testing.B) {
	for _, payloadBytes := range []int{64, 1024, 16384} {
		msg := benchmarkSampleRaftMessage(payloadBytes)
		b.Run(fmt.Sprintf("payload=%d", payloadBytes), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(payloadBytes))
			for i := 0; i < b.N; i++ {
				f, err := encodeFramePooled("p1/e2", msg, DefaultMaxFrameBytes)
				if err != nil {
					b.Fatalf("encodeFramePooled: %v", err)
				}
				if len(f.data) == 0 {
					b.Fatal("empty frame")
				}
				f.release()
			}
		})
	}
}

func BenchmarkEncodeFrame_MsgApp(b *testing.B) {
	for _, tc := range []struct {
		name         string
		entries      int
		payloadBytes int
	}{
		{name: "entries=1/payload=256", entries: 1, payloadBytes: 256},
		{name: "entries=8/payload=256", entries: 8, payloadBytes: 256},
		{name: "entries=1/payload=4096", entries: 1, payloadBytes: 4096},
	} {
		ents := make([]*raftpb.Entry, tc.entries)
		payload := bytes.Repeat([]byte("x"), tc.payloadBytes)
		for i := range ents {
			ents[i] = &raftpb.Entry{
				Type:  raftpb.EntryNormal.Enum(),
				Term:  proto.Uint64(7),
				Index: proto.Uint64(uint64(43 + i)),
				Data:  payload,
			}
		}
		msg := &raftpb.Message{
			Type:    raftpb.MsgApp.Enum(),
			From:    proto.Uint64(1),
			To:      proto.Uint64(2),
			Term:    proto.Uint64(7),
			LogTerm: proto.Uint64(7),
			Index:   proto.Uint64(42),
			Commit:  proto.Uint64(41),
			Entries: ents,
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(tc.entries * tc.payloadBytes))
			for i := 0; i < b.N; i++ {
				f, err := encodeFramePooled("p1/e2", msg, DefaultMaxFrameBytes)
				if err != nil {
					b.Fatalf("encodeFramePooled: %v", err)
				}
				if len(f.data) == 0 {
					b.Fatal("empty frame")
				}
				f.release()
			}
		})
	}
}

func BenchmarkEncodeFrame_MsgHeartbeat(b *testing.B) {
	msg := &raftpb.Message{
		Type:    raftpb.MsgHeartbeat.Enum(),
		From:    proto.Uint64(1),
		To:      proto.Uint64(2),
		Term:    proto.Uint64(9),
		Commit:  proto.Uint64(1234),
		Context: []byte("hb-ctx"),
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		f, err := encodeFramePooled("p1/e2", msg, DefaultMaxFrameBytes)
		if err != nil {
			b.Fatalf("encodeFramePooled: %v", err)
		}
		if len(f.data) == 0 {
			b.Fatal("empty frame")
		}
		f.release()
	}
}

func BenchmarkReadFrameScratch(b *testing.B) {
	for _, payloadBytes := range []int{64, 1024, 16384} {
		msg := benchmarkSampleRaftMessage(payloadBytes)
		raw, err := encodeFrame("p1/e2", msg, DefaultMaxFrameBytes)
		if err != nil {
			b.Fatalf("encodeFrame: %v", err)
		}
		b.Run(fmt.Sprintf("payload=%d", payloadBytes), func(b *testing.B) {
			var (
				rd      bytes.Reader
				scratch []byte
				lastKey string
			)
			b.ReportAllocs()
			b.SetBytes(int64(payloadBytes))
			for i := 0; i < b.N; i++ {
				rd.Reset(raw)
				_, got, err := readFrameWithScratch(&rd, DefaultMaxFrameBytes, &scratch, &lastKey)
				if err != nil {
					b.Fatalf("readFrameWithScratch: %v", err)
				}
				if got.GetIndex() != 42 {
					b.Fatalf("unexpected index %d", got.GetIndex())
				}
			}
		})
	}
}

func BenchmarkReadFrameScratch_MultiRangeAndLarge(b *testing.B) {
	const numRanges = 64
	for _, payloadBytes := range []int{256, 4096, 96 << 10} {
		frames := make([][]byte, numRanges)
		for i := 0; i < numRanges; i++ {
			msg := benchmarkSampleRaftMessage(payloadBytes)
			raw, err := encodeFrame(fmt.Sprintf("range-%d/e1", i+1), msg, DefaultMaxFrameBytes)
			if err != nil {
				b.Fatalf("encodeFrame(%d): %v", i, err)
			}
			frames[i] = raw
		}
		b.Run(fmt.Sprintf("ranges=%d/payload=%d", numRanges, payloadBytes), func(b *testing.B) {
			var (
				rd bytes.Reader
				st frameReadState
			)
			b.ReportAllocs()
			b.SetBytes(int64(payloadBytes))
			for i := 0; i < b.N; i++ {
				rd.Reset(frames[i%numRanges])
				_, got, err := readFrameWithState(&rd, DefaultMaxFrameBytes, &st)
				if err != nil {
					b.Fatalf("readFrameWithState: %v", err)
				}
				if got.GetIndex() != 42 {
					b.Fatalf("unexpected index %d", got.GetIndex())
				}
			}
		})
	}
}
