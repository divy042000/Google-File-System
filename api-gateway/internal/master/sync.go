package master

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
)

// SyncChange mirrors master SyncEvent JSON.
type SyncChange struct {
	Seq      int64    `json:"seq"`
	Op       string   `json:"op"`
	Path     string   `json:"path"`
	NewPath  string   `json:"new_path,omitempty"`
	ClientID string   `json:"client_id"`
	DeviceID string   `json:"device_id,omitempty"`
	Version  int64    `json:"version"`
	Size     int64    `json:"size,omitempty"`
	Hashes   []string `json:"hashes,omitempty"`
	Ts       int64    `json:"ts"`
}

func (c *Control) SyncChanges(ctx context.Context, since int64, prefix, clientID string) ([]SyncChange, int64, error) {
	q := url.Values{}
	q.Set("since", strconv.FormatInt(since, 10))
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if clientID != "" {
		q.Set("client_id", clientID)
	}
	var out struct {
		Changes []SyncChange `json:"changes"`
		Now     int64        `json:"now"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/sync/changes", q, nil, &out); err != nil {
		return nil, 0, err
	}
	return out.Changes, out.Now, nil
}

// SyncWatchURL returns the master SSE endpoint (gateway proxies with auth).
func (c *Control) SyncWatchURL(since int64, prefix, clientID string) string {
	q := url.Values{}
	q.Set("since", strconv.FormatInt(since, 10))
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if clientID != "" {
		q.Set("client_id", clientID)
	}
	return c.Base + "/v1/sync/watch?" + q.Encode()
}

// ProxySyncWatch copies master SSE to the response writer.
func (c *Control) ProxySyncWatch(ctx context.Context, since int64, prefix, clientID string, w http.ResponseWriter) error {
	u := c.SyncWatchURL(since, prefix, clientID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
		return fmt.Errorf("watch: %s", string(b))
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		return fmt.Errorf("streaming unsupported")
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return werr
			}
			flusher.Flush()
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
}

// DecodeSyncSSELine parses a single SSE data payload.
func DecodeSyncSSELine(data []byte) (SyncChange, error) {
	var ev SyncChange
	err := json.Unmarshal(data, &ev)
	return ev, err
}
