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

func TestMergeScratchDecode_OversizedDetachesBankAndErrorClears(t *testing.T) {
	st := OriginStamp{Timestamp: hlc.Timestamp{WallTime: 5_000_000, Logical: 1}, RegionID: "us-east", NodeID: 1}
	var sc MergeScratch

	// Warm bank 0 with a 1-field payload and bank 1 with a 2-field payload so
	// both bank slices have non-nil backing arrays for the reuse checks below.
	smallF := EncodeFieldLWW(NewFieldLWW(map[string][]byte{"a": []byte("small")}, st))
	twoFields := EncodeFieldLWW(NewFieldLWW(map[string][]byte{"a": []byte("first"), "b": []byte("second")}, st))
	if _, err := sc.DecodeFieldLWW(smallF); err != nil {
		t.Fatalf("warm DecodeFieldLWW: %v", err)
	}
	if _, err := sc.DecodeFieldLWW(twoFields); err != nil {
		t.Fatalf("warm DecodeFieldLWW 2: %v", err)
	}

	bigVal := bytes.Repeat([]byte("X"), mergeScratchMaxRetainBytes+1024)
	bigF := EncodeFieldLWW(NewFieldLWW(map[string][]byte{"big": bigVal}, st))
	gotF, err := sc.DecodeFieldLWW(bigF)
	if err != nil {
		t.Fatalf("oversized DecodeFieldLWW: %v", err)
	}
	if len(gotF.Fields) != 1 || !bytes.Equal(gotF.Fields[0].Value, bigVal) {
		t.Fatalf("oversized FieldLWW value corrupted")
	}
	if sc.decodeFieldBank[0].fields != nil {
		t.Fatalf("expected bank 0 fields detached after oversized arena, got len=%d cap=%d", len(sc.decodeFieldBank[0].fields), cap(sc.decodeFieldBank[0].fields))
	}
	if cap(sc.decodeFieldBank[0].valBuf) > mergeScratchMaxRetainBytes {
		t.Fatalf("expected bank 0 valBuf capped, got cap=%d", cap(sc.decodeFieldBank[0].valBuf))
	}

	// Partial error after decoding a valid first field into reused bank 1 must
	// clear bank 1 fields so caller raw slices are not retained.
	truncated := twoFields[:len(twoFields)-3]
	if _, err := sc.DecodeFieldLWW(truncated); err == nil {
		t.Fatalf("expected error on truncated two-field FieldLWW")
	}
	for i, f := range sc.decodeFieldBank[1].fields {
		if f.Value != nil || f.Name != "" {
			t.Fatalf("expected bank 1 field[%d] cleared after error, got %+v", i, f)
		}
	}

	// Warm ORSet bank 0, then decode an oversized element.
	var smallO ORSet
	smallO.Add([]byte("tiny"), st)
	rawSmallO := EncodeORSet(smallO)
	if _, err := sc.DecodeORSet(rawSmallO); err != nil {
		t.Fatalf("warm DecodeORSet: %v", err)
	}
	if _, err := sc.DecodeORSet(rawSmallO); err != nil {
		t.Fatalf("warm DecodeORSet 2: %v", err)
	}

	var bigO ORSet
	bigO.Add(bigVal, st)
	rawBigO := EncodeORSet(bigO)
	gotO, err := sc.DecodeORSet(rawBigO)
	if err != nil {
		t.Fatalf("oversized DecodeORSet: %v", err)
	}
	if len(gotO.Entries) != 1 || !bytes.Equal(gotO.Entries[0].Element, bigVal) {
		t.Fatalf("oversized ORSet element corrupted")
	}
	if sc.decodeORBank[0].entries != nil {
		t.Fatalf("expected ORSet bank 0 entries detached after oversized elemBuf")
	}
	if cap(sc.decodeORBank[0].elemBuf) > mergeScratchMaxRetainBytes {
		t.Fatalf("expected ORSet bank 0 elemBuf capped, got cap=%d", cap(sc.decodeORBank[0].elemBuf))
	}

	// Trailing-byte error on ORSet bank 1 must clear entries/tags/removed.
	var errO ORSet
	errO.Add(bytes.Repeat([]byte("Z"), 4096), st)
	rawErrO := append(EncodeORSet(errO), 0x00)
	if _, err := sc.DecodeORSet(rawErrO); err == nil {
		t.Fatalf("expected error on trailing-byte ORSet")
	}
	for i, e := range sc.decodeORBank[1].entries {
		if e.Element != nil || e.Tags != nil {
			t.Fatalf("expected ORSet bank 1 entry[%d] cleared after error, got %+v", i, e)
		}
	}

	// Trailing-byte error on PN-counter with large non-interned RegionID must clear slots.
	var smallC PNCounter
	smallC.Add("us-east", 1, 5)
	if _, err := sc.DecodePNCounter(EncodePNCounter(smallC)); err != nil {
		t.Fatalf("warm DecodePNCounter: %v", err)
	}
	if _, err := sc.DecodePNCounter(EncodePNCounter(smallC)); err != nil {
		t.Fatalf("warm DecodePNCounter 2: %v", err)
	}
	var bigRegionC PNCounter
	bigRegionC.Add(string(bytes.Repeat([]byte("R"), mergeScratchMaxInternBytes+64)), 1, 9)
	rawErrC := append(EncodePNCounter(bigRegionC), 0x00)
	if _, err := sc.DecodePNCounter(rawErrC); err == nil {
		t.Fatalf("expected error on trailing-byte PNCounter")
	}
	for i, sl := range sc.decodeSlotBank[0] {
		if sl.RegionID != "" || sl.NodeID != 0 {
			t.Fatalf("expected PNCounter bank 0 slot[%d] cleared after error, got %+v", i, sl)
		}
	}
}
