package server

import (
	"sync"
)

// requiredReplicaCount matches assignChunks SelectReplicas(..., 2, ...).
const requiredReplicaCount = 2

// ChunkLocations is the placement reused across files that share a content hash.
type ChunkLocations struct {
	Leader   string
	Replicas []string
}

// DedupIndex maps chunk content hash -> leader+replica addresses.
type DedupIndex struct {
	mu     sync.RWMutex
	byHash map[string]ChunkLocations
}

// NewDedupIndex returns an empty hash index.
func NewDedupIndex() *DedupIndex {
	return &DedupIndex{byHash: map[string]ChunkLocations{}}
}

// Lookup returns previously recorded placement for hash.
func (d *DedupIndex) Lookup(hash string) (ChunkLocations, bool) {
	if d == nil || hash == "" {
		return ChunkLocations{}, false
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	loc, ok := d.byHash[hash]
	return copyLocations(loc), ok
}

// Remember stores or refreshes placement for hash.
func (d *DedupIndex) Remember(hash string, loc ChunkLocations) {
	if d == nil || hash == "" || loc.Leader == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.byHash[hash] = copyLocations(loc)
}

// Forget removes a hash from the in-memory placement index.
func (d *DedupIndex) Forget(hash string) {
	if d == nil || hash == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.byHash, hash)
}

// IndexPacket records one chunk assignment by its content hash.
func (d *DedupIndex) IndexPacket(p ChunkPacket) {
	if p.ChunkHash == "" || p.LeaderAddress == "" {
		return
	}
	d.Remember(p.ChunkHash, locationsFromPacket(p))
}

// IndexMetadata indexes every chunk assignment on a file record.
func (d *DedupIndex) IndexMetadata(meta FileMetadata) {
	for _, p := range meta.ChunkAssignments {
		d.IndexPacket(p)
	}
}

// ScanMetadata builds locations for hash by scanning file records (no mongo).
func ScanMetadata(files []FileMetadata, hash string) (ChunkLocations, bool) {
	if hash == "" {
		return ChunkLocations{}, false
	}
	for _, meta := range files {
		for _, p := range meta.ChunkAssignments {
			if p.ChunkHash == hash && p.LeaderAddress != "" {
				return locationsFromPacket(p), true
			}
		}
		for i, h := range meta.ChunkHashes {
			if h != hash {
				continue
			}
			if i < len(meta.ChunkAssignments) && meta.ChunkAssignments[i].LeaderAddress != "" {
				return locationsFromPacket(meta.ChunkAssignments[i]), true
			}
		}
	}
	return ChunkLocations{}, false
}

func locationsFromPacket(p ChunkPacket) ChunkLocations {
	return ChunkLocations{
		Leader:   p.LeaderAddress,
		Replicas: append([]string(nil), p.ReplicaAddresses...),
	}
}

func copyLocations(loc ChunkLocations) ChunkLocations {
	return ChunkLocations{
		Leader:   loc.Leader,
		Replicas: append([]string(nil), loc.Replicas...),
	}
}

// liveLocations keeps leader/replicas that still appear in activeAddrs.
func liveLocations(loc ChunkLocations, activeAddrs map[string]bool) ChunkLocations {
	out := ChunkLocations{}
	if activeAddrs[loc.Leader] {
		out.Leader = loc.Leader
	}
	for _, r := range loc.Replicas {
		if !activeAddrs[r] || r == out.Leader {
			continue
		}
		out.Replicas = append(out.Replicas, r)
	}
	return out
}

// topUpReplicas appends candidate addresses until replicas has need entries.
// Candidates already used as leader or replica are skipped.
func topUpReplicas(leader string, replicas []string, need int, candidates []string) []string {
	if need <= 0 {
		return append([]string(nil), replicas...)
	}
	out := append([]string(nil), replicas...)
	seen := map[string]bool{leader: true}
	for _, r := range out {
		seen[r] = true
	}
	for _, c := range candidates {
		if len(out) >= need {
			break
		}
		if c == "" || seen[c] {
			continue
		}
		seen[c] = true
		out = append(out, c)
	}
	return out
}

// hasRedundancy reports whether leader plus replicas meet the required replica count.
func hasRedundancy(loc ChunkLocations, needReplicas int) bool {
	return loc.Leader != "" && len(loc.Replicas) >= needReplicas
}
