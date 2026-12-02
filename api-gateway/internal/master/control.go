package master

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// Control talks to the master's HEALTH_ADDR HTTP control plane.
type Control struct {
	Base   string
	HTTP   *http.Client
}

func ControlFromEnv() *Control {
	base := strings.TrimRight(os.Getenv("MASTER_HTTP_URL"), "/")
	if base == "" {
		base = "http://master_server_container:8082"
	}
	return &Control{
		Base: base,
		HTTP: &http.Client{Timeout: 20 * time.Second},
	}
}

func (c *Control) do(ctx context.Context, method, path string, q url.Values, body any, out any) error {
	if c == nil || c.Base == "" {
		return fmt.Errorf("master http control unavailable")
	}
	u := c.Base + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rdr)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		var er struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(payload, &er)
		if er.Error == "" {
			er.Error = string(payload)
		}
		return fmt.Errorf("%s", er.Error)
	}
	if out != nil {
		return json.Unmarshal(payload, out)
	}
	return nil
}

func (c *Control) Mkdir(ctx context.Context, path, clientID string) error {
	return c.do(ctx, http.MethodPost, "/v1/dirs", nil, map[string]string{"path": path, "client_id": clientID}, nil)
}

func (c *Control) Rmdir(ctx context.Context, path, clientID string) error {
	q := url.Values{"path": {path}, "client_id": {clientID}}
	return c.do(ctx, http.MethodDelete, "/v1/dirs", q, nil, nil)
}

func (c *Control) Rename(ctx context.Context, from, to, clientID string) error {
	return c.do(ctx, http.MethodPost, "/v1/dirs/rename", nil, map[string]string{
		"from": from, "to": to, "client_id": clientID,
	}, nil)
}

func (c *Control) ListDir(ctx context.Context, path, clientID string) (map[string]any, error) {
	q := url.Values{"path": {path}, "client_id": {clientID}}
	out := map[string]any{}
	if err := c.do(ctx, http.MethodGet, "/v1/dirs", q, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Control) Drain(ctx context.Context, serverID string) error {
	return c.do(ctx, http.MethodPost, "/v1/servers/drain", nil, map[string]string{"server_id": serverID}, nil)
}

func (c *Control) Rebalance(ctx context.Context) error {
	return c.do(ctx, http.MethodPost, "/v1/servers/rebalance", nil, map[string]any{}, nil)
}

func (c *Control) Status(ctx context.Context) (map[string]any, error) {
	out := map[string]any{}
	if err := c.do(ctx, http.MethodGet, "/v1/admin/status", nil, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Control) Compact(ctx context.Context) error {
	return c.do(ctx, http.MethodPost, "/v1/compaction/run", nil, map[string]any{}, nil)
}
