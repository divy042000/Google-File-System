package server

import (
	"context"
	"fmt"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

// drainServer evacuates chunks off a server onto other active replicas.
func (ms *MasterServer) drainServer(serverID string) {
	if ms == nil || !ms.IsPrimary() {
		return
	}
	addr := ms.serverAddresses[serverID]
	if addr == "" {
		log.Printf("⚠️ drain: unknown server %s", serverID)
		return
	}
	log.Printf("🚚 draining chunk server %s (%s)", serverID, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cur, err := ms.db.Collection("file_metadata").Find(ctx, bson.M{})
	if err != nil {
		log.Printf("⚠️ drain list files: %v", err)
		return
	}
	defer cur.Close(ctx)

	moved := 0
	for cur.Next(ctx) {
		var meta FileMetadata
		if cur.Decode(&meta) != nil {
			continue
		}
		changed := false
		for i := range meta.ChunkAssignments {
			p := &meta.ChunkAssignments[i]
			holds := p.LeaderAddress == addr
			for _, r := range p.ReplicaAddresses {
				if r == addr {
					holds = true
					break
				}
			}
			if !holds {
				continue
			}
			chunkID := fmt.Sprintf("%s_%d", p.ChunkHash, p.ChunkIndex)
			holders := ms.chunkHoldersSnapshot()[chunkID]
			addrBy := ms.addressByServerSnapshot()
			live := []string{}
			for _, sid := range holders {
				if a := addrBy[sid]; a != "" && a != addr {
					live = append(live, a)
				}
			}
			targets := ms.activeAddressesNotHolding(append(live, addr), addrBy)
			// Prefer non-draining targets.
			var target string
			for _, t := range targets {
				sid := ""
				for id, a := range addrBy {
					if a == t {
						sid = id
						break
					}
				}
				if sid != "" {
					if _, draining := ms.drainingServers.Load(sid); draining {
						continue
					}
				}
				target = t
				break
			}
			if target == "" || len(live) == 0 {
				log.Printf("⚠️ drain skip %s: no source/target", chunkID)
				continue
			}
			source := live[0]
			rctx, rcancel := context.WithTimeout(ctx, 45*time.Second)
			data, err := downloadChunkFromServer(rctx, source, p.ChunkHash, p.ChunkIndex)
			if err != nil {
				rcancel()
				log.Printf("⚠️ drain download %s: %v", chunkID, err)
				continue
			}
			err = sendChunkToServer(rctx, target, p.FileID, p.ChunkHash, p.ChunkIndex, data)
			rcancel()
			if err != nil {
				log.Printf("⚠️ drain send %s: %v", chunkID, err)
				continue
			}
			// Remove drained address from placement; add target.
			if p.LeaderAddress == addr {
				p.LeaderAddress = target
			}
			newReps := []string{}
			for _, r := range p.ReplicaAddresses {
				if r != addr && r != p.LeaderAddress {
					newReps = append(newReps, r)
				}
			}
			if target != p.LeaderAddress {
				newReps = append(newReps, target)
			}
			p.ReplicaAddresses = uniqueNonEmpty(newReps)
			_ = sendChunkDeleteRequest(addr, chunkID)
			changed = true
			moved++
		}
		if changed {
			_, _ = ms.db.Collection("file_metadata").ReplaceOne(ctx, bson.M{"_id": meta.ID}, meta)
			_ = ms.appendEvent(ctx, EventFileRegistered, meta)
		}
	}
	ms.drainingServers.Delete(serverID)
	log.Printf("✅ drain complete for %s moved=%d", serverID, moved)
}

func (ms *MasterServer) runRebalancePass() {
	if ms == nil || !ms.IsPrimary() {
		return
	}
	log.Printf("⚖️ rebalance pass starting")
	// Conservative: repair under-replicated then skip overloaded leaders by repairing onto lighter nodes.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	_ = ms.repairUnderReplicated(ctx)
	log.Printf("⚖️ rebalance pass finished")
}

// activeAddresses skips draining servers when selecting placement.
func (ms *MasterServer) isDrainingAddr(addr string) bool {
	for sid, a := range ms.serverAddresses {
		if a != addr {
			continue
		}
		if _, ok := ms.drainingServers.Load(sid); ok {
			return true
		}
	}
	return false
}
