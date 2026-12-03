package sync

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// FileState tracks last known local/remote identity for a synced path.
type FileState struct {
	RemotePath   string   `json:"remote_path"`
	LocalRel     string   `json:"local_rel"`
	LocalHash    string   `json:"local_hash"` // sha256 of file bytes
	RemoteHashes []string `json:"remote_hashes"`
	RemoteVer    int64    `json:"remote_ver"`
	LocalMtime   int64    `json:"local_mtime"`
	Dirty        bool     `json:"dirty"`
}

// Index is a durable JSON map of sync state.
type Index struct {
	mu       sync.Mutex
	path     string
	DeviceID string            `json:"device_id"`
	Cursor   int64             `json:"cursor"`
	Files    map[string]*FileState `json:"files"` // key = remote path
}

func LoadIndex(path, deviceID string) (*Index, error) {
	idx := &Index{
		path:     path,
		DeviceID: deviceID,
		Files:    map[string]*FileState{},
	}
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return idx, nil
		}
		return nil, err
	}
	if err := json.Unmarshal(b, idx); err != nil {
		return nil, err
	}
	if idx.Files == nil {
		idx.Files = map[string]*FileState{}
	}
	if idx.DeviceID == "" {
		idx.DeviceID = deviceID
	}
	idx.path = path
	return idx, nil
}

func (idx *Index) Save() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(idx.path), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(idx, "", "  ")
	if err != nil {
		return err
	}
	tmp := idx.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, idx.path)
}

func (idx *Index) Get(remote string) *FileState {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.Files[remote]
}

func (idx *Index) Put(st *FileState) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.Files[st.RemotePath] = st
}

func (idx *Index) Delete(remote string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	delete(idx.Files, remote)
}

func (idx *Index) SetCursor(c int64) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if c > idx.Cursor {
		idx.Cursor = c
	}
}

func (idx *Index) GetCursor() int64 {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.Cursor
}
