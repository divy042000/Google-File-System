package server

import (
	"context"
	"log"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const leaseID = "global"

type LeaseDoc struct {
	ID            string    `bson:"_id"`
	Holder        string    `bson:"holder"`
	AdvertiseAddr string    `bson:"advertise_addr"`
	Epoch         int64     `bson:"epoch"`
	ExpiresAt     time.Time `bson:"expires_at"`
}

type LeaseManager struct {
	col           *mongo.Collection
	nodeID        string
	advertiseAddr string
	ttl           time.Duration

	mu     sync.Mutex
	held   bool
	epoch  int64
	holder string
	addr   string
}

func NewLeaseManager(col *mongo.Collection, nodeID, advertiseAddr string, ttl time.Duration) *LeaseManager {
	return &LeaseManager{
		col:           col,
		nodeID:        nodeID,
		advertiseAddr: advertiseAddr,
		ttl:           ttl,
	}
}

func (lm *LeaseManager) Epoch() int64 {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.epoch
}

func (lm *LeaseManager) Held() bool {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.held
}

// HeldAtEpoch reports whether this node currently holds the lease at epoch.
// Useful for fencing: reject work stamped with a stale epoch after takeover.
func (lm *LeaseManager) HeldAtEpoch(epoch int64) bool {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.held && lm.epoch == epoch
}

func (lm *LeaseManager) HolderAddr() string {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.addr
}

func (lm *LeaseManager) RefreshView(ctx context.Context) (*LeaseDoc, error) {
	var doc LeaseDoc
	err := lm.col.FindOne(ctx, bson.M{"_id": leaseID}).Decode(&doc)
	if err == mongo.ErrNoDocuments {
		lm.mu.Lock()
		lm.held = false
		lm.holder = ""
		lm.addr = ""
		lm.mu.Unlock()
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	lm.mu.Lock()
	lm.epoch = doc.Epoch
	lm.holder = doc.Holder
	lm.addr = doc.AdvertiseAddr
	lm.held = doc.Holder == lm.nodeID && time.Now().Before(doc.ExpiresAt)
	lm.mu.Unlock()
	return &doc, nil
}

func (lm *LeaseManager) AcquireOrRenew(ctx context.Context, allowTakeover bool) (bool, int64, error) {
	now := time.Now()
	expires := now.Add(lm.ttl)
	current, err := lm.RefreshView(ctx)
	if err != nil {
		return false, 0, err
	}

	if current == nil {
		doc := LeaseDoc{
			ID:            leaseID,
			Holder:        lm.nodeID,
			AdvertiseAddr: lm.advertiseAddr,
			Epoch:         1,
			ExpiresAt:     expires,
		}
		_, err := lm.col.InsertOne(ctx, doc)
		if err != nil {
			return false, 0, err
		}
		lm.mu.Lock()
		lm.held = true
		lm.epoch = 1
		lm.holder = lm.nodeID
		lm.addr = lm.advertiseAddr
		lm.mu.Unlock()
		return true, 1, nil
	}

	if current.Holder == lm.nodeID {
		res, err := lm.col.UpdateOne(ctx,
			bson.M{"_id": leaseID, "holder": lm.nodeID, "epoch": current.Epoch},
			bson.M{"$set": bson.M{"expires_at": expires, "advertise_addr": lm.advertiseAddr}},
		)
		if err != nil {
			return false, current.Epoch, err
		}
		ok := res.MatchedCount == 1
		lm.mu.Lock()
		lm.held = ok
		if ok {
			lm.addr = lm.advertiseAddr
		}
		lm.mu.Unlock()
		return ok, current.Epoch, nil
	}

	if !allowTakeover {
		return false, current.Epoch, nil
	}
	if now.Before(current.ExpiresAt) {
		return false, current.Epoch, nil
	}

	newEpoch := current.Epoch + 1
	res, err := lm.col.UpdateOne(ctx,
		bson.M{
			"_id":        leaseID,
			"epoch":      current.Epoch,
			"expires_at": bson.M{"$lte": now},
		},
		bson.M{"$set": bson.M{
			"holder":         lm.nodeID,
			"advertise_addr": lm.advertiseAddr,
			"epoch":          newEpoch,
			"expires_at":     expires,
		}},
		options.Update(),
	)
	if err != nil {
		return false, current.Epoch, err
	}
	ok := res.MatchedCount == 1
	if ok {
		lm.mu.Lock()
		lm.held = true
		lm.epoch = newEpoch
		lm.holder = lm.nodeID
		lm.addr = lm.advertiseAddr
		lm.mu.Unlock()
		log.Printf("🔑 acquired master lease epoch=%d", newEpoch)
	}
	return ok, newEpoch, nil
}

func (lm *LeaseManager) Expired(ctx context.Context) (bool, error) {
	doc, err := lm.RefreshView(ctx)
	if err != nil {
		return false, err
	}
	if doc == nil {
		return true, nil
	}
	return time.Now().After(doc.ExpiresAt), nil
}
