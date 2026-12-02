package server

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

// StartRepairLoop launches a background goroutine that periodically scans for
// under-replicated chunks and attempts conservative re-replication when a
// healthy source replica exists.
func (ms *MasterServer) StartRepairLoop() {
	go ms.repairLoop()
}

func (ms *MasterServer) repairLoop() {
	interval := repairInterval()
	log.Printf("🛠️ under-replication repair loop interval=%s", interval)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// Small delay so heartbeats can populate inventory after startup.
	time.Sleep(15 * time.Second)
	ms.runRepairPass()

	for range ticker.C {
		ms.runRepairPass()
	}
}

func repairInterval() time.Duration {
	raw := os.Getenv("REPAIR_INTERVAL_SEC")
	if raw == "" {
		return 300 * time.Second
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		log.Printf("⚠️ invalid REPAIR_INTERVAL_SEC=%q, using 300s", raw)
		return 300 * time.Second
	}
	return time.Duration(sec) * time.Second
}

func (ms *MasterServer) runRepairPass() {
	if ms == nil || !ms.IsPrimary() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := ms.repairUnderReplicated(ctx); err != nil {
		log.Printf("⚠️ repair pass failed: %v", err)
	}
}

func (ms *MasterServer) repairUnderReplicated(ctx context.Context) error {
	if ms.db == nil || ms.hm == nil {
		return nil
	}

	holders := ms.chunkHoldersSnapshot()
	addrByServer := ms.addressByServerSnapshot()
	serverByAddr := reverseAddresses(addrByServer)

	cur, err := ms.db.Collection("file_metadata").Find(ctx, bson.M{})
	if err != nil {
		return fmt.Errorf("list file_metadata: %w", err)
	}
	defer cur.Close(ctx)

	underCount := 0
	repaired := 0
	for cur.Next(ctx) {
		var meta FileMetadata
		if err := cur.Decode(&meta); err != nil {
			log.Printf("⚠️ repair: decode file_metadata: %v", err)
			continue
		}
		for _, packet := range meta.ChunkAssignments {
			chunkID := fmt.Sprintf("%s_%d", packet.ChunkHash, packet.ChunkIndex)
			expected := uniqueNonEmpty(append([]string{packet.LeaderAddress}, packet.ReplicaAddresses...))
			desired := len(expected)
			if desired == 0 {
				desired = 1
			}

			liveHolders := holders[chunkID]
			liveAddrs := make([]string, 0, len(liveHolders))
			for _, sid := range liveHolders {
				if addr := addrByServer[sid]; addr != "" {
					liveAddrs = append(liveAddrs, addr)
				}
			}
			liveAddrs = uniqueNonEmpty(liveAddrs)

			if len(liveAddrs) >= desired {
				continue
			}

			underCount++
			log.Printf("⚠️ under-replicated chunk %s file=%s have=%d want=%d holders=%v expected=%v",
				chunkID, meta.FileName, len(liveAddrs), desired, liveAddrs, expected)

			if len(liveAddrs) == 0 {
				log.Printf("⚠️ repair skipped for %s: no live source replica", chunkID)
				continue
			}

			missing := missingAddresses(expected, liveAddrs)
			// Prefer restoring an assigned replica; otherwise pick any active non-holder.
			targets := missing
			if len(targets) == 0 {
				targets = ms.activeAddressesNotHolding(liveAddrs, addrByServer)
			}
			if len(targets) == 0 {
				log.Printf("⚠️ repair skipped for %s: no eligible target server", chunkID)
				continue
			}

			source := liveAddrs[0]
			target := targets[0]
			if target == source {
				log.Printf("⚠️ repair skipped for %s: source and target identical", chunkID)
				continue
			}
			// Ensure target address still maps to an active/registered server when known.
			if sid, ok := serverByAddr[target]; ok && !ms.hm.IsChunkServerActive(sid) {
				log.Printf("⚠️ repair skipped for %s: target %s inactive", chunkID, target)
				continue
			}

			rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			data, err := downloadChunkFromServer(rctx, source, packet.ChunkHash, packet.ChunkIndex)
			if err != nil {
				cancel()
				log.Printf("⚠️ repair download %s from %s failed: %v", chunkID, source, err)
				continue
			}
			err = sendChunkToServer(rctx, target, packet.FileID, packet.ChunkHash, packet.ChunkIndex, data)
			cancel()
			if err != nil {
				log.Printf("⚠️ repair SendChunk %s to %s failed: %v", chunkID, target, err)
				continue
			}
			if err := ms.applyRepairPlacement(ctx, meta, packet, target); err != nil {
				log.Printf("⚠️ repair metadata update for %s failed: %v", chunkID, err)
			}
			repaired++
			metricRepairSuccess.Add(1)
			log.Printf("✅ repaired chunk %s: re-replicated %s -> %s (%d bytes)", chunkID, source, target, len(data))
		}
	}
	if err := cur.Err(); err != nil {
		return err
	}
	if underCount > 0 || repaired > 0 {
		log.Printf("🛠️ repair pass complete: under_replicated=%d repaired=%d", underCount, repaired)
	}
	return nil
}

func (ms *MasterServer) chunkHoldersSnapshot() map[string][]string {
	out := make(map[string][]string)
	if ms.hm == nil {
		return out
	}
	ms.hm.mu.Lock()
	defer ms.hm.mu.Unlock()
	for sid, info := range ms.hm.ChunkServers {
		if info == nil {
			continue
		}
		for _, chunkID := range info.StoredChunks {
			out[chunkID] = append(out[chunkID], sid)
		}
	}
	return out
}

func (ms *MasterServer) addressByServerSnapshot() map[string]string {
	out := make(map[string]string)
	for k, v := range ms.serverAddresses {
		out[k] = v
	}
	return out
}

func (ms *MasterServer) activeAddressesNotHolding(liveAddrs []string, addrByServer map[string]string) []string {
	holding := make(map[string]bool, len(liveAddrs))
	for _, a := range liveAddrs {
		holding[a] = true
	}
	var targets []string
	for sid, addr := range addrByServer {
		if addr == "" || holding[addr] {
			continue
		}
		if !ms.hm.IsChunkServerActive(sid) {
			continue
		}
		targets = append(targets, addr)
	}
	return targets
}

func reverseAddresses(addrByServer map[string]string) map[string]string {
	out := make(map[string]string, len(addrByServer))
	for sid, addr := range addrByServer {
		if addr != "" {
			out[addr] = sid
		}
	}
	return out
}

func uniqueNonEmpty(vals []string) []string {
	seen := make(map[string]bool, len(vals))
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

func missingAddresses(expected, have []string) []string {
	haveSet := make(map[string]bool, len(have))
	for _, a := range have {
		haveSet[a] = true
	}
	var missing []string
	for _, a := range expected {
		if a == "" || haveSet[a] {
			continue
		}
		missing = append(missing, a)
	}
	return missing
}

// applyRepairPlacement updates file_metadata so clients see the restored replica.
func (ms *MasterServer) applyRepairPlacement(ctx context.Context, meta FileMetadata, packet ChunkPacket, target string) error {
	updated := false
	for i := range meta.ChunkAssignments {
		p := &meta.ChunkAssignments[i]
		if p.ChunkHash != packet.ChunkHash || p.ChunkIndex != packet.ChunkIndex {
			continue
		}
		if p.LeaderAddress == "" {
			p.LeaderAddress = target
			updated = true
		} else if p.LeaderAddress != target {
			found := false
			for _, r := range p.ReplicaAddresses {
				if r == target {
					found = true
					break
				}
			}
			if !found {
				p.ReplicaAddresses = append(p.ReplicaAddresses, target)
				updated = true
			}
		}
		break
	}
	if !updated {
		return nil
	}
	_, err := ms.db.Collection("file_metadata").ReplaceOne(ctx, bson.M{"_id": meta.ID}, meta)
	if err != nil {
		return err
	}
	ms.dataManager.fileMetadata.Lock()
	ms.dataManager.fileMetadata.m[meta.ID] = meta
	ms.dataManager.fileMetadata.Unlock()
	if ms.dedup != nil {
		ms.dedup.IndexMetadata(meta)
	}
	return ms.appendEvent(ctx, EventFileRegistered, meta)
}
