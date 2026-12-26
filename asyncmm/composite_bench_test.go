package asyncmm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/tree-db/treedb-distributed/crdt"
	"github.com/tree-db/treedb-distributed/hlc"
)

func TestMergeCompositeEncoded_BitIdenticalToMergeCompositeCRDT(t *testing.T) {
	st1 := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_000, Logical: 1}, RegionID: "us-east", NodeID: 1}
	st2 := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_100, Logical: 1}, RegionID: "eu-west", NodeID: 2}

	var c1, c2 crdt.PNCounter
	c1.Add("us-east", 1, 10)
	c2.Add("eu-west", 2, 7)

	var s1, s2 crdt.ORSet
	s1.Add([]byte("item-a"), st1)
	s2.Add([]byte("item-b"), st2)

	a := CompositeCRDT{
		Fields:   crdt.NewFieldLWW(map[string][]byte{"name": []byte(`"alice"`), "city": []byte(`"nyc"`)}, st1),
		Counters: map[string]crdt.PNCounter{"clicks": c1, "zero": {Slots: []crdt.PNCounterSlot{{RegionID: "us-east", NodeID: 1}}}},
		Sets:     map[string]crdt.ORSet{"cart": s1, "empty": {}},
	}
	b := CompositeCRDT{
		Fields:   crdt.NewFieldLWW(map[string][]byte{"city": []byte(`"berlin"`), "tier": []byte(`"pro"`)}, st2),
		Counters: map[string]crdt.PNCounter{"clicks": c2},
		Sets:     map[string]crdt.ORSet{"cart": s2},
	}

	rawA := EncodeCompositeCRDT(a)
	rawB := EncodeCompositeCRDT(b)
	want := EncodeCompositeCRDT(MergeCompositeCRDT(a, b))

	var sc crdt.MergeScratch
	gotAB, _, _, err := MergeEncoded(ConflictPolicyCRDT, rawA, rawB, &sc)
	if err != nil {
		t.Fatalf("MergeEncoded(A,B): %v", err)
	}
	gotBA, _, _, err := MergeEncoded(ConflictPolicyCRDT, rawB, rawA, &sc)
	if err != nil {
		t.Fatalf("MergeEncoded(B,A): %v", err)
	}
	if !bytes.Equal(gotAB, want) {
		t.Fatalf("MergeEncoded(A,B) != EncodeCompositeCRDT(MergeCompositeCRDT(A,B))")
	}
	if !bytes.Equal(gotAB, gotBA) {
		t.Fatalf("MergeEncoded not commutative across A,B vs B,A")
	}

	// Verify >127 keys uvarint count splice matches EncodeCompositeCRDT exactly.
	bigA := CompositeCRDT{
		Fields:   a.Fields,
		Counters: make(map[string]crdt.PNCounter, 140),
		Sets:     make(map[string]crdt.ORSet, 140),
	}
	bigB := CompositeCRDT{
		Fields:   b.Fields,
		Counters: make(map[string]crdt.PNCounter, 140),
		Sets:     make(map[string]crdt.ORSet, 140),
	}
	for i := 0; i < 140; i++ {
		var ca, cb crdt.PNCounter
		ca.Add("us-east", 1, int64(i+1))
		cb.Add("eu-west", 2, int64(i+2))
		bigA.Counters[fmt.Sprintf("c-%03d", i)] = ca
		bigB.Counters[fmt.Sprintf("c-%03d", i+5)] = cb
		var sa, sb crdt.ORSet
		sa.Add([]byte(fmt.Sprintf("e-%03d", i)), st1)
		sb.Add([]byte(fmt.Sprintf("e-%03d", i)), st2)
		bigA.Sets[fmt.Sprintf("s-%03d", i)] = sa
		bigB.Sets[fmt.Sprintf("s-%03d", i+5)] = sb
	}
	rawBigA, rawBigB := EncodeCompositeCRDT(bigA), EncodeCompositeCRDT(bigB)
	wantBig := EncodeCompositeCRDT(MergeCompositeCRDT(bigA, bigB))
	gotBig, _, _, err := MergeEncoded(ConflictPolicyCRDT, rawBigA, rawBigB, &sc)
	if err != nil {
		t.Fatalf("MergeEncoded big (>127 keys): %v", err)
	}
	if !bytes.Equal(gotBig, wantBig) {
		t.Fatalf("MergeEncoded big (>127 keys) mismatch")
	}

	// Verify unsorted/duplicate wire map falls back cleanly on both single-sided and two-sided merges.
	unsorted := append([]byte{codecMagicComposite, codecVersion1}, appendLenBytes(nil, crdt.EncodeFieldLWW(a.Fields))...)
	unsorted = binary.AppendUvarint(unsorted, 3)
	unsorted = appendLenBytes(appendLenBytes(unsorted, []byte("z_ctr")), crdt.EncodePNCounter(c1))
	unsorted = appendLenBytes(appendLenBytes(unsorted, []byte("")), crdt.EncodePNCounter(crdt.PNCounter{}))
	unsorted = appendLenBytes(appendLenBytes(unsorted, []byte("a_ctr")), crdt.EncodePNCounter(c2))
	unsorted = binary.AppendUvarint(unsorted, 0)
	wantUnsorted := EncodeCompositeCRDT(CompositeCRDT{
		Fields:   a.Fields,
		Counters: map[string]crdt.PNCounter{"a_ctr": c2, "z_ctr": c1},
	})
	gotUnsorted, _, _, err := MergeEncoded(ConflictPolicyCRDT, nil, unsorted, &sc)
	if err != nil {
		t.Fatalf("MergeEncoded unsorted fallback: %v", err)
	}
	if !bytes.Equal(gotUnsorted, wantUnsorted) {
		t.Fatalf("MergeEncoded unsorted fallback mismatch")
	}
	wantTwoSidedFallback := EncodeCompositeCRDT(MergeCompositeCRDT(a, CompositeCRDT{
		Fields:   a.Fields,
		Counters: map[string]crdt.PNCounter{"a_ctr": c2, "z_ctr": c1},
	}))
	gotTwoSidedFallback, _, _, err := MergeEncoded(ConflictPolicyCRDT, rawA, unsorted, &sc)
	if err != nil {
		t.Fatalf("MergeEncoded two-sided unsorted fallback: %v", err)
	}
	if !bytes.Equal(gotTwoSidedFallback, wantTwoSidedFallback) {
		t.Fatalf("MergeEncoded two-sided unsorted fallback mismatch")
	}

	// Verify trailing bytes fail closed.
	if _, _, _, err := MergeEncoded(ConflictPolicyCRDT, rawA, append(bytes.Clone(rawB), 0x00), &sc); err == nil {
		t.Fatalf("expected error on trailing bytes")
	}

	// Verify merged outputs are compact (result-sized, not oversized by superseded inputs).
	largeLive := crdt.EncodeWholeRow(crdt.WholeRowLWW{Stamp: st1, Payload: bytes.Repeat([]byte("A"), 16<<10)})
	tombstone := crdt.EncodeWholeRow(crdt.WholeRowLWW{Stamp: st2, Deleted: true})
	for _, tc := range []struct {
		name string
		sc   *crdt.MergeScratch
	}{{"with_scratch", &sc}, {"nil_scratch", nil}} {
		out, _, _, err := MergeEncoded(ConflictPolicyCRDT, largeLive, tombstone, tc.sc)
		if err != nil {
			t.Fatalf("WholeRow tombstone merge (%s): %v", tc.name, err)
		}
		if cap(out) > len(out)+64 {
			t.Fatalf("WholeRow tombstone merge (%s) retained oversized buffer: len=%d cap=%d", tc.name, len(out), cap(out))
		}
		bigComp := EncodeCompositeCRDT(CompositeCRDT{
			Fields: crdt.NewFieldLWW(map[string][]byte{"blob": bytes.Repeat([]byte("B"), 16<<10)}, st1),
		})
		delFields := crdt.FieldLWWEnvelope{RowDeleteStamp: st2}
		delComp := EncodeCompositeCRDT(CompositeCRDT{Fields: delFields})
		compOut, _, _, err := MergeEncoded(ConflictPolicyCRDT, bigComp, delComp, tc.sc)
		if err != nil {
			t.Fatalf("Composite delete merge (%s): %v", tc.name, err)
		}
		if cap(compOut) > len(compOut)+64 {
			t.Fatalf("Composite delete merge (%s) retained oversized buffer: len=%d cap=%d", tc.name, len(compOut), cap(compOut))
		}
	}
}

func BenchmarkMergeEncoded_CompositeCRDT_WithScratch(b *testing.B) {
	st1 := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_000, Logical: 1}, RegionID: "us-east", NodeID: 1}
	st2 := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_100, Logical: 1}, RegionID: "eu-west", NodeID: 2}
	var c1, c2 crdt.PNCounter
	c1.Add("us-east", 1, 10)
	c2.Add("eu-west", 2, 7)
	var s1, s2 crdt.ORSet
	s1.Add([]byte("item-a"), st1)
	s2.Add([]byte("item-b"), st2)
	rawA := EncodeCompositeCRDT(CompositeCRDT{
		Fields:   crdt.NewFieldLWW(map[string][]byte{"name": []byte(`"alice"`), "city": []byte(`"nyc"`)}, st1),
		Counters: map[string]crdt.PNCounter{"clicks": c1},
		Sets:     map[string]crdt.ORSet{"cart": s1},
	})
	rawB := EncodeCompositeCRDT(CompositeCRDT{
		Fields:   crdt.NewFieldLWW(map[string][]byte{"city": []byte(`"berlin"`), "tier": []byte(`"pro"`)}, st2),
		Counters: map[string]crdt.PNCounter{"clicks": c2},
		Sets:     map[string]crdt.ORSet{"cart": s2},
	})
	var sc crdt.MergeScratch
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, _, _, err := MergeEncoded(ConflictPolicyCRDT, rawA, rawB, &sc)
		if err != nil || len(out) == 0 {
			b.Fatalf("MergeEncoded err=%v len=%d", err, len(out))
		}
	}
}
