package control

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Assignment struct {
	ChunkHash  string   `json:"chunk_hash"`
	ChunkIndex int32    `json:"chunk_index"`
	Leader     string   `json:"leader"`
	Replicas   []string `json:"replicas"`
}

type FileResult struct {
	FileID       string                `json:"file_id"`
	FileFormat   string                `json:"file_format"`
	TotalSize    int64                 `json:"total_size"`
	ChunkCount   int32                 `json:"chunk_count"`
	ChunkHashes  []string              `json:"chunk_hashes"`
	ClientID     string                `json:"client_id"`
	Assignments  map[string]Assignment `json:"chunk_assignments"`
	Capability   string                `json:"capability"`
}

type Client struct {
	Gateway string
	Token   string
	HTTP    *http.Client
}

func New(gateway, token string) *Client {
	return &Client{Gateway: strings.TrimRight(gateway, "/"), Token: token, HTTP: &http.Client{Timeout: 60 * time.Second}}
}

func TokenPath() (string, error) {
	dir, err := os.UserHomeDir()
	if err != nil || dir == "" {
		dir = os.TempDir()
	}
	return filepath.Join(dir, ".shardfs", "access_token"), nil
}

func SaveToken(token string) error {
	path, err := TokenPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(token), 0600)
}

func LoadToken() (string, error) {
	if v := strings.TrimSpace(os.Getenv("ACCESS_TOKEN")); v != "" {
		return v, nil
	}
	path, err := TokenPath()
	if err != nil {
		return "", err
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("not logged in (%s): %w", path, err)
	}
	return strings.TrimSpace(string(b)), nil
}

func Login(authURL, username, password string) (string, error) {
	body, _ := json.Marshal(map[string]string{"username": username, "password": password})
	resp, err := http.Post(strings.TrimRight(authURL, "/")+"/v1/auth/login", "application/json", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("login failed: %s", payload)
	}
	var out struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(payload, &out); err != nil {
		return "", err
	}
	if out.AccessToken == "" {
		return "", fmt.Errorf("login response missing access_token")
	}
	return out.AccessToken, nil
}

type RegisterRequest struct {
	FileName        string   `json:"file_name"`
	FileFormat      string   `json:"file_format"`
	TotalSize       int64    `json:"total_size"`
	ChunkCount      int32    `json:"chunk_count"`
	ChunkSizes      []int64  `json:"chunk_sizes"`
	ChunkHashes     []string `json:"chunk_hashes"`
	Timestamp       int64    `json:"timestamp"`
	Priority        int32    `json:"priority"`
	RedundancyLevel int32    `json:"redundancy_level"`
	CompressionUsed bool     `json:"compression_used"`
}

func (c *Client) Register(req RegisterRequest) (*FileResult, error) {
	var out FileResult
	if err := c.do(http.MethodPost, "/v1/files", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) Metadata(name string) (*FileResult, error) {
	var out FileResult
	if err := c.do(http.MethodGet, "/v1/files?name="+url.QueryEscape(name), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type AppendRequest struct {
	FileName    string   `json:"file_name"`
	TotalSize   int64    `json:"total_size"`
	ChunkCount  int32    `json:"chunk_count"`
	ChunkSizes  []int64  `json:"chunk_sizes"`
	ChunkHashes []string `json:"chunk_hashes"`
}

func (c *Client) Append(req AppendRequest) (*FileResult, error) {
	var out FileResult
	if err := c.do(http.MethodPost, "/v1/files/append", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) Delete(name string) error {
	return c.do(http.MethodDelete, "/v1/files?name="+url.QueryEscape(name), nil, nil)
}

type ListedFile struct {
	FileName   string `json:"file_name"`
	FileID     string `json:"file_id"`
	TotalSize  int64  `json:"total_size"`
	ChunkCount int32  `json:"chunk_count"`
}

func (c *Client) List() ([]ListedFile, error) {
	var out struct {
		Files []ListedFile `json:"files"`
	}
	if err := c.do(http.MethodGet, "/v1/files", nil, &out); err != nil {
		return nil, err
	}
	return out.Files, nil
}

func (c *Client) Mkdir(path string) error {
	return c.do(http.MethodPost, "/v1/dirs", map[string]string{"path": path}, nil)
}

func (c *Client) Rmdir(path string) error {
	return c.do(http.MethodDelete, "/v1/dirs?path="+url.QueryEscape(path), nil, nil)
}

func (c *Client) Rename(from, to string) error {
	return c.do(http.MethodPost, "/v1/dirs/rename", map[string]string{"from": from, "to": to}, nil)
}

func (c *Client) ListDir(path string) (map[string]any, error) {
	out := map[string]any{}
	if err := c.do(http.MethodGet, "/v1/dirs?path="+url.QueryEscape(path), nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// SyncChange is a remote mutation for multi-device sync.
type SyncChange struct {
	Seq      int64    `json:"seq"`
	Op       string   `json:"op"`
	Path     string   `json:"path"`
	NewPath  string   `json:"new_path,omitempty"`
	DeviceID string   `json:"device_id,omitempty"`
	Version  int64    `json:"version"`
	Size     int64    `json:"size,omitempty"`
	Hashes   []string `json:"hashes,omitempty"`
	Ts       int64    `json:"ts"`
}

func (c *Client) SyncChanges(since int64, prefix string) ([]SyncChange, int64, error) {
	q := url.Values{}
	q.Set("since", fmt.Sprintf("%d", since))
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	var out struct {
		Changes []SyncChange `json:"changes"`
		Now     int64        `json:"now"`
	}
	if err := c.do(http.MethodGet, "/v1/sync/changes?"+q.Encode(), nil, &out); err != nil {
		return nil, 0, err
	}
	return out.Changes, out.Now, nil
}

func (c *Client) Overwrite(req RegisterRequest) (*FileResult, error) {
	var out FileResult
	if err := c.do(http.MethodPut, "/v1/files", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Capability asks the gateway for a fresh chunk capability. The access token stays on this client.
func (c *Client) Capability(fileID, fileName, op string) (string, error) {
	var out struct {
		Capability string `json:"capability"`
	}
	err := c.do(http.MethodPost, "/v1/capabilities", map[string]string{
		"file_id":   fileID,
		"file_name": fileName,
		"op":        op,
	}, &out)
	if err != nil {
		return "", err
	}
	if out.Capability == "" {
		return "", fmt.Errorf("gateway capability response was empty")
	}
	return out.Capability, nil
}

func (c *Client) do(method, path string, body any, dest any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, c.Gateway+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("gateway %s %s: %s", method, path, strings.TrimSpace(string(payload)))
	}
	if dest == nil || len(payload) == 0 {
		return nil
	}
	return json.Unmarshal(payload, dest)
}
