package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	pb "master_server/proto"
)

const (
	EventChunkServerRegistered = "ChunkServerRegistered"
	EventFileRegistered        = "FileRegistered"
	EventChunkReported         = "ChunkReported"
	EventFileDeleted           = "FileDeleted"
	EventHeartbeatApplied      = "HeartbeatApplied"
	EventServerDeactivated     = "ServerDeactivated"
	EventSnapshotMarker        = "SnapshotMarker"
)

type EventDoc struct {
	Seq        uint64 `bson:"seq"`
	Epoch      int64  `bson:"epoch"`
	Type       string `bson:"type"`
	OccurredAt int64  `bson:"occurred_at"`
	Payload    []byte `bson:"payload"`
	Checksum   string `bson:"checksum"`
}

func (e EventDoc) ToProto() *pb.MasterEventMsg {
	return &pb.MasterEventMsg{
		Seq:        e.Seq,
		Epoch:      e.Epoch,
		Type:       e.Type,
		OccurredAt: e.OccurredAt,
		Payload:    e.Payload,
		Checksum:   e.Checksum,
	}
}

func checksumPayload(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

type eventSubscriber struct {
	fromSeq uint64
	ch      chan EventDoc
}

type EventLog struct {
	col  *mongo.Collection
	mu   sync.Mutex
	seq  uint64
	subs map[int]*eventSubscriber
	next int
}

func NewEventLog(col *mongo.Collection) *EventLog {
	return &EventLog{
		col:  col,
		subs: make(map[int]*eventSubscriber),
	}
}

func (l *EventLog) EnsureIndexes(ctx context.Context) error {
	_, err := l.col.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "seq", Value: 1}},
		Options: options.Index().SetUnique(true),
	})
	return err
}

func (l *EventLog) LoadHead(ctx context.Context) error {
	opts := options.FindOne().SetSort(bson.D{{Key: "seq", Value: -1}})
	var doc EventDoc
	err := l.col.FindOne(ctx, bson.M{}, opts).Decode(&doc)
	if err == mongo.ErrNoDocuments {
		l.seq = 0
		return nil
	}
	if err != nil {
		return err
	}
	l.seq = doc.Seq
	return nil
}

func (l *EventLog) LastSeq() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.seq
}

func (l *EventLog) Observe(seq uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if seq > l.seq {
		l.seq = seq
	}
}

func (l *EventLog) LoadHeadSeq(ctx context.Context) uint64 {
	_ = l.LoadHead(ctx)
	return l.LastSeq()
}

func (l *EventLog) Append(ctx context.Context, epoch int64, typ string, payload []byte) (EventDoc, error) {
	l.mu.Lock()
	l.seq++
	doc := EventDoc{
		Seq:        l.seq,
		Epoch:      epoch,
		Type:       typ,
		OccurredAt: time.Now().Unix(),
		Payload:    payload,
		Checksum:   checksumPayload(payload),
	}
	l.mu.Unlock()

	_, err := l.col.InsertOne(ctx, doc)
	if err != nil {
		return EventDoc{}, err
	}
	l.broadcast(doc)
	return doc, nil
}

func (l *EventLog) broadcast(doc EventDoc) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for id, sub := range l.subs {
		if doc.Seq < sub.fromSeq {
			continue
		}
		select {
		case sub.ch <- doc:
		default:
			log.Printf("⚠️ dropping live event %d for slow subscriber %d", doc.Seq, id)
		}
	}
}

func (l *EventLog) Subscribe(fromSeq uint64) (int, <-chan EventDoc) {
	ch := make(chan EventDoc, 256)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.next++
	id := l.next
	l.subs[id] = &eventSubscriber{fromSeq: fromSeq, ch: ch}
	return id, ch
}

func (l *EventLog) Unsubscribe(id int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if sub, ok := l.subs[id]; ok {
		close(sub.ch)
		delete(l.subs, id)
	}
}

func (l *EventLog) ReadFrom(ctx context.Context, fromSeq uint64) ([]EventDoc, error) {
	cur, err := l.col.Find(ctx, bson.M{"seq": bson.M{"$gte": fromSeq}}, options.Find().SetSort(bson.D{{Key: "seq", Value: 1}}))
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var out []EventDoc
	if err := cur.All(ctx, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (l *EventLog) CompactHeartbeats(ctx context.Context, beforeSeq uint64) error {
	if beforeSeq == 0 {
		return nil
	}
	_, err := l.col.DeleteMany(ctx, bson.M{
		"type": EventHeartbeatApplied,
		"seq":  bson.M{"$lte": beforeSeq},
	})
	return err
}

type ChunkServerRegisteredPayload struct {
	ServerID string `bson:"server_id"`
	Address  string `bson:"address"`
}

type ChunkReportedPayload struct {
	ChunkId  string `bson:"chunk_id"`
	ServerId string `bson:"server_id"`
	Version  int32  `bson:"version"`
}

type FileDeletedPayload struct {
	FileName string `bson:"file_name"`
	ClientId string `bson:"client_id"`
}

type HeartbeatAppliedPayload struct {
	ServerId     string   `bson:"server_id"`
	StoragePath  string   `bson:"storage_path"`
	FreeSpace    int64    `bson:"free_space"`
	TotalSpace   int64    `bson:"total_space"`
	CPUUsage     float32  `bson:"cpu_usage"`
	MemoryUsage  float32  `bson:"memory_usage"`
	NetworkUsage float32  `bson:"network_usage"`
	Load         float32  `bson:"load"`
	ChunkIds     []string `bson:"chunk_ids"`
}

type ServerDeactivatedPayload struct {
	ServerID string `bson:"server_id"`
}

type SnapshotMarkerPayload struct {
	SnapshotSeq uint64 `bson:"snapshot_seq"`
}
