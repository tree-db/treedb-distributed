package crdt

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/tree-db/treedb-distributed/hlc"
)

func TestMergeScratchDecode_BitIdenticalAndZeroAlloc(t *testing.T) {
	st1 := OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_000, Logical: 1}, RegionID: "us-east", NodeID: 1}
	st2 := OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_100, Logical: 2}, RegionID: "eu-central", NodeID: 2}
	st3 := OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_200, Logical: 3}, RegionID: "ap-northeast", NodeID: 3}

	fA := NewFieldLWW(map[string][]byte{"name": []byte(`"alice"`), "theme": []byte(`"dark"`), "bio": []byte(`"systems"`)}, st1)
	fB := NewFieldLWW(map[string][]byte{"theme": []byte(`"light"`), "lang": []byte(`"go"`)}, st2)
	fB.DeleteField("bio", st3)
	rawFA, rawFB := EncodeFieldLWW(fA), EncodeFieldLWW(fB)

	var cA, cB PNCounter
	cA.Add("us-east", 1, 10)
	cA.Add("eu-central", 2, -3)
	cB.Add("ap-northeast", 3, 25)
	cB.Add("us-east", 1, 14)
	rawCA, rawCB := EncodePNCounter(cA), EncodePNCounter(cB)

	var oA, oB ORSet
	oA.Add([]byte("alpha"), st1)
	oA.Add([]byte("beta"), st2)
	oA.Remove([]byte("alpha"), st3.Timestamp)
	oB.Add([]byte("beta"), st3)
	oB.Add([]byte("gamma"), st2)
	rawOA, rawOB := EncodeORSet(oA), EncodeORSet(oB)

	var sc MergeScratch

	// Decode pairs into ping-pong decode banks and merge without aliasing.
	gotFA, err := sc.DecodeFieldLWW(rawFA)
	if err != nil {
		t.Fatalf("DecodeFieldLWW A: %v", err)
	}
	gotFB, err := sc.DecodeFieldLWW(rawFB)
	if err != nil {
		t.Fatalf("DecodeFieldLWW B: %v", err)
	}
	wantFM := EncodeFieldLWW(MergeFieldLWW(fA, fB))
	gotFM := EncodeFieldLWW(sc.MergeFieldLWW(gotFA, gotFB))
	if !bytes.Equal(gotFM, wantFM) {
		t.Fatalf("FieldLWW scratch decode+merge mismatch")
	}

	gotCA, err := sc.DecodePNCounter(rawCA)
	if err != nil {
		t.Fatalf("DecodePNCounter A: %v", err)
	}
	gotCB, err := sc.DecodePNCounter(rawCB)
	if err != nil {
		t.Fatalf("DecodePNCounter B: %v", err)
	}
	wantCM := EncodePNCounter(MergePNCounter(cA, cB))
	gotCM := EncodePNCounter(sc.MergePNCounter(gotCA, gotCB))
	if !bytes.Equal(gotCM, wantCM) {
		t.Fatalf("PNCounter scratch decode+merge mismatch")
	}

	gotOA, err := sc.DecodeORSet(rawOA)
	if err != nil {
		t.Fatalf("DecodeORSet A: %v", err)
	}
	gotOB, err := sc.DecodeORSet(rawOB)
	if err != nil {
		t.Fatalf("DecodeORSet B: %v", err)
	}
	wantOM := EncodeORSet(MergeORSet(oA, oB))
	gotOM := EncodeORSet(sc.MergeORSet(gotOA, gotOB))
	if !bytes.Equal(gotOM, wantOM) {
		t.Fatalf("ORSet scratch decode+merge mismatch")
	}

	// Verify growth re-binding when decoding a larger ORSet after a small one.
	var bigO ORSet
	for i := 0; i < 64; i++ {
		bigO.Add([]byte(fmt.Sprintf("elem-%03d-payload-for-buffer-growth", i)), OriginStamp{
			Timestamp: hlc.Timestamp{WallTime: int64(2_000_000 + i), Logical: uint32(i)},
			RegionID:  "us-east",
			NodeID:    uint64(i + 1),
		})
	}
	rawBigO := EncodeORSet(bigO)
	gotBigO, err := sc.DecodeORSet(rawBigO)
	if err != nil {
		t.Fatalf("DecodeORSet bigO: %v", err)
	}
	if !bytes.Equal(EncodeORSet(gotBigO), rawBigO) {
		t.Fatalf("DecodeORSet growth re-bind mismatch")
	}

	// Verify corrupt inputs fail closed without breaking subsequent valid decodes.
	if _, err := sc.DecodeFieldLWW([]byte{0x02, 0x01, 0xff}); err == nil {
		t.Fatal("expected error on truncated FieldLWW")
	}
	if _, err := sc.DecodePNCounter([]byte{0x03, 0x01, 0xff}); err == nil {
		t.Fatal("expected error on truncated PNCounter")
	}
	if _, err := sc.DecodeORSet([]byte{0x04, 0x01, 0xff}); err == nil {
		t.Fatal("expected error on truncated ORSet")
	}
	if gotAfter, err := sc.DecodeORSet(rawOA); err != nil || !bytes.Equal(EncodeORSet(gotAfter), rawOA) {
		t.Fatalf("DecodeORSet after corrupt input failed: err=%v", err)
	}

	// Steady-state zero allocations once banks and intern table are warm.
	allocs := testing.AllocsPerRun(50, func() {
		a, err1 := sc.DecodeORSet(rawOA)
		b, err2 := sc.DecodeORSet(rawOB)
		if err1 != nil || err2 != nil {
			t.Fatalf("decode err: %v %v", err1, err2)
		}
		_ = sc.MergeORSet(a, b)
	})
	if allocs > 0 {
		t.Fatalf("expected 0 allocs/op for warm scratch ORSet decode+merge, got %.1f", allocs)
	}
}
