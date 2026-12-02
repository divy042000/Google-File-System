package server

import "testing"

func TestDedupIndexRememberAndLookup(t *testing.T) {
	idx := NewDedupIndex()
	loc := ChunkLocations{Leader: "a:1", Replicas: []string{"b:1", "c:1"}}
	idx.Remember("hash-a", loc)

	got, ok := idx.Lookup("hash-a")
	if !ok {
		t.Fatal("expected hit")
	}
	if got.Leader != "a:1" || len(got.Replicas) != 2 || got.Replicas[0] != "b:1" {
		t.Fatalf("lookup = %+v", got)
	}
	got.Replicas[0] = "mutated"
	again, _ := idx.Lookup("hash-a")
	if again.Replicas[0] != "b:1" {
		t.Fatal("lookup returned a live alias of stored replicas")
	}
	if _, ok := idx.Lookup("missing"); ok {
		t.Fatal("missing hash returned a hit")
	}
}

func TestScanMetadataFindsHash(t *testing.T) {
	files := []FileMetadata{{
		ID: "f1",
		ChunkHashes: []string{"h0", "h1"},
		ChunkAssignments: []ChunkPacket{
			{ChunkHash: "h0", LeaderAddress: "L0", ReplicaAddresses: []string{"R0", "R1"}},
			{ChunkHash: "h1", LeaderAddress: "L1", ReplicaAddresses: []string{"R2"}},
		},
	}}
	loc, ok := ScanMetadata(files, "h0")
	if !ok || loc.Leader != "L0" || len(loc.Replicas) != 2 {
		t.Fatalf("scan h0 = %+v ok=%v", loc, ok)
	}
	if _, ok := ScanMetadata(files, "nope"); ok {
		t.Fatal("unexpected hit")
	}
}

func TestLiveLocationsAndTopUp(t *testing.T) {
	active := map[string]bool{"L": true, "R1": true, "N1": true, "N2": true}
	loc := liveLocations(ChunkLocations{
		Leader:   "L",
		Replicas: []string{"R1", "dead", "L"},
	}, active)
	if loc.Leader != "L" || len(loc.Replicas) != 1 || loc.Replicas[0] != "R1" {
		t.Fatalf("live = %+v", loc)
	}
	if hasRedundancy(loc, requiredReplicaCount) {
		t.Fatal("should need top-up")
	}
	filled := topUpReplicas(loc.Leader, loc.Replicas, requiredReplicaCount, []string{"N1", "N2", "L", "R1"})
	if len(filled) != 2 || filled[0] != "R1" || filled[1] != "N1" {
		t.Fatalf("top-up = %v", filled)
	}
	if !hasRedundancy(ChunkLocations{Leader: loc.Leader, Replicas: filled}, requiredReplicaCount) {
		t.Fatal("top-up did not restore redundancy")
	}
}

func TestIndexMetadata(t *testing.T) {
	idx := NewDedupIndex()
	idx.IndexMetadata(FileMetadata{
		ChunkAssignments: []ChunkPacket{
			{ChunkHash: "shared", LeaderAddress: "lead", ReplicaAddresses: []string{"r1", "r2"}},
		},
	})
	loc, ok := idx.Lookup("shared")
	if !ok || loc.Leader != "lead" {
		t.Fatalf("indexed = %+v ok=%v", loc, ok)
	}
}
