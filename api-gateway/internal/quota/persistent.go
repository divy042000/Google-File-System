package quota

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// PersistentStorage backs StorageTracker with a JSON file so quotas survive restarts.
type PersistentStorage struct {
	*StorageTracker
	path string
	mu   sync.Mutex
}

// PersistentFromEnv loads STORAGE_QUOTA_BYTES and optional STORAGE_QUOTA_FILE.
func PersistentFromEnv() *PersistentStorage {
	limit := envInt64("STORAGE_QUOTA_BYTES", 0)
	base := NewStorage(limit)
	path := os.Getenv("STORAGE_QUOTA_FILE")
	if path == "" {
		path = filepath.Join(os.TempDir(), "shardfs_storage_quotas.json")
	}
	ps := &PersistentStorage{StorageTracker: base, path: path}
	ps.load()
	return ps
}

func (p *PersistentStorage) load() {
	if p == nil || p.path == "" || p.StorageTracker == nil {
		return
	}
	b, err := os.ReadFile(p.path)
	if err != nil {
		return
	}
	var used map[string]int64
	if json.Unmarshal(b, &used) != nil {
		return
	}
	p.StorageTracker.mu.Lock()
	defer p.StorageTracker.mu.Unlock()
	for k, v := range used {
		p.StorageTracker.used[k] = v
	}
}

func (p *PersistentStorage) save() {
	if p == nil || p.path == "" || p.StorageTracker == nil {
		return
	}
	p.StorageTracker.mu.Lock()
	snap := make(map[string]int64, len(p.StorageTracker.used))
	for k, v := range p.StorageTracker.used {
		snap[k] = v
	}
	p.StorageTracker.mu.Unlock()
	b, err := json.Marshal(snap)
	if err != nil {
		return
	}
	_ = os.MkdirAll(filepath.Dir(p.path), 0o755)
	_ = os.WriteFile(p.path, b, 0o644)
}

// Add records bytes and persists.
func (p *PersistentStorage) Add(subject string, bytes int64) {
	if p == nil || p.StorageTracker == nil {
		return
	}
	p.StorageTracker.Add(subject, bytes)
	p.save()
}

// Release frees bytes and persists.
func (p *PersistentStorage) Release(subject string, bytes int64) {
	if p == nil || p.StorageTracker == nil {
		return
	}
	p.StorageTracker.Release(subject, bytes)
	p.save()
}
