package quota

import (
	"os"
	"strconv"
	"sync"
)

// StorageTracker enforces a soft per-subject byte quota across create/append.
type StorageTracker struct {
	limit int64
	mu    sync.Mutex
	used  map[string]int64
}

// NewStorage returns a tracker. limit <= 0 disables enforcement.
func NewStorage(limitBytes int64) *StorageTracker {
	return &StorageTracker{
		limit: limitBytes,
		used:  map[string]int64{},
	}
}

// StorageFromEnv reads STORAGE_QUOTA_BYTES (0 = disabled).
func StorageFromEnv() *StorageTracker {
	return NewStorage(envInt64("STORAGE_QUOTA_BYTES", 0))
}

// Allow reports whether subject may write addBytes more data.
func (s *StorageTracker) Allow(subject string, addBytes int64) bool {
	if s == nil || s.limit <= 0 {
		return true
	}
	if subject == "" {
		subject = "_"
	}
	if addBytes < 0 {
		addBytes = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.used[subject]+addBytes <= s.limit
}

// Add records successful write bytes for subject.
func (s *StorageTracker) Add(subject string, bytes int64) {
	if s == nil || s.limit <= 0 || bytes == 0 {
		return
	}
	if subject == "" {
		subject = "_"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.used[subject] += bytes
	if s.used[subject] < 0 {
		s.used[subject] = 0
	}
}

// Release subtracts bytes after delete (best-effort).
func (s *StorageTracker) Release(subject string, bytes int64) {
	if s == nil || s.limit <= 0 || bytes == 0 {
		return
	}
	if subject == "" {
		subject = "_"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.used[subject] -= bytes
	if s.used[subject] < 0 {
		s.used[subject] = 0
	}
}

// Usage returns current and limit bytes for subject.
func (s *StorageTracker) Usage(subject string) (used, limit int64) {
	if s == nil {
		return 0, 0
	}
	if subject == "" {
		subject = "_"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.used[subject], s.limit
}

func envInt64(key string, def int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}
