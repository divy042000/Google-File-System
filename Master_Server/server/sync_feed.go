package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const syncEventsCollection = "sync_events"

// SyncEvent is a cross-device change notification for a path under a sync prefix.
type SyncEvent struct {
	Seq      int64    `bson:"seq" json:"seq"`
	Op       string   `bson:"op" json:"op"` // put | delete | rename
	Path     string   `bson:"path" json:"path"`
	NewPath  string   `bson:"new_path,omitempty" json:"new_path,omitempty"`
	ClientID string   `bson:"client_id" json:"client_id"`
	DeviceID string   `bson:"device_id,omitempty" json:"device_id,omitempty"`
	Version  int64    `bson:"version" json:"version"`
	Size     int64    `bson:"size,omitempty" json:"size,omitempty"`
	Hashes   []string `bson:"hashes,omitempty" json:"hashes,omitempty"`
	Ts       int64    `bson:"ts" json:"ts"`
}

type syncHub struct {
	mu   sync.Mutex
	subs map[chan SyncEvent]struct{}
}

func newSyncHub() *syncHub {
	return &syncHub{subs: map[chan SyncEvent]struct{}{}}
}

func (h *syncHub) subscribe() chan SyncEvent {
	ch := make(chan SyncEvent, 32)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

func (h *syncHub) unsubscribe(ch chan SyncEvent) {
	h.mu.Lock()
	delete(h.subs, ch)
	h.mu.Unlock()
	close(ch)
}

func (h *syncHub) broadcast(ev SyncEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

var syncSeq atomic.Int64

func (ms *MasterServer) initSyncFeed(ctx context.Context) {
	if ms.syncHub == nil {
		ms.syncHub = newSyncHub()
	}
	if ms.db == nil {
		return
	}
	var last SyncEvent
	err := ms.db.Collection(syncEventsCollection).FindOne(ctx, bson.M{}, options.FindOne().SetSort(bson.D{{Key: "seq", Value: -1}})).Decode(&last)
	if err == nil && last.Seq > 0 {
		syncSeq.Store(last.Seq)
	}
}

func (ms *MasterServer) recordSyncEvent(op, path, newPath, clientID, deviceID string, version, size int64, hashes []string) {
	if ms == nil || ms.db == nil || path == "" {
		return
	}
	ev := SyncEvent{
		Seq:      syncSeq.Add(1),
		Op:       op,
		Path:     path,
		NewPath:  newPath,
		ClientID: clientID,
		DeviceID: deviceID,
		Version:  version,
		Size:     size,
		Hashes:   append([]string(nil), hashes...),
		Ts:       time.Now().Unix(),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := ms.db.Collection(syncEventsCollection).InsertOne(ctx, ev); err != nil {
		log.Printf("⚠️ sync event insert: %v", err)
		return
	}
	if ms.syncHub != nil {
		ms.syncHub.broadcast(ev)
	}
}

func (ms *MasterServer) listSyncChanges(ctx context.Context, since int64, prefix, clientID string, limit int64) ([]SyncEvent, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	q := bson.M{"seq": bson.M{"$gt": since}}
	if clientID != "" {
		q["client_id"] = clientID
	}
	if prefix != "" && prefix != "/" {
		q["path"] = bson.M{"$regex": "^" + escapeRegex(strings.TrimRight(prefix, "/"))}
	}
	cur, err := ms.db.Collection(syncEventsCollection).Find(ctx, q, options.Find().SetSort(bson.D{{Key: "seq", Value: 1}}).SetLimit(limit))
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var out []SyncEvent
	for cur.Next(ctx) {
		var ev SyncEvent
		if cur.Decode(&ev) == nil {
			out = append(out, ev)
		}
	}
	return out, cur.Err()
}

func (ms *MasterServer) handleSyncChanges(w http.ResponseWriter, r *http.Request) {
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	prefix := r.URL.Query().Get("prefix")
	clientID := r.URL.Query().Get("client_id")
	limit, _ := strconv.ParseInt(r.URL.Query().Get("limit"), 10, 64)
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	evs, err := ms.listSyncChanges(ctx, since, prefix, clientID, limit)
	if err != nil {
		writeHTTPErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if evs == nil {
		evs = []SyncEvent{}
	}
	writeHTTPJSON(w, http.StatusOK, map[string]any{"changes": evs, "now": syncSeq.Load()})
}

func (ms *MasterServer) handleSyncWatch(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeHTTPErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	prefix := r.URL.Query().Get("prefix")
	clientID := r.URL.Query().Get("client_id")

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	// Catch-up first.
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	evs, err := ms.listSyncChanges(ctx, since, prefix, clientID, 500)
	cancel()
	if err == nil {
		for _, ev := range evs {
			if !syncPrefixMatch(prefix, ev.Path) {
				continue
			}
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "data: %s\n\n", b)
			if ev.Seq > since {
				since = ev.Seq
			}
		}
		flusher.Flush()
	}

	if ms.syncHub == nil {
		ms.syncHub = newSyncHub()
	}
	ch := ms.syncHub.subscribe()
	defer ms.syncHub.unsubscribe(ch)

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if clientID != "" && ev.ClientID != clientID {
				continue
			}
			if !syncPrefixMatch(prefix, ev.Path) && (ev.NewPath == "" || !syncPrefixMatch(prefix, ev.NewPath)) {
				continue
			}
			if ev.Seq <= since {
				continue
			}
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "data: %s\n\n", b)
			flusher.Flush()
			since = ev.Seq
		}
	}
}

func syncPrefixMatch(prefix, path string) bool {
	if prefix == "" || prefix == "/" {
		return true
	}
	prefix = strings.TrimRight(prefix, "/")
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}
