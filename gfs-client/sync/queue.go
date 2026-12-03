package sync

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// PendingOp is an offline write to replay later.
type PendingOp struct {
	Op         string `json:"op"` // put | delete
	LocalPath  string `json:"local_path"`
	RemotePath string `json:"remote_path"`
}

type Queue struct {
	mu   sync.Mutex
	path string
	Ops  []PendingOp `json:"ops"`
}

func LoadQueue(path string) (*Queue, error) {
	q := &Queue{path: path}
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return q, nil
		}
		return nil, err
	}
	if err := json.Unmarshal(b, q); err != nil {
		return nil, err
	}
	q.path = path
	return q, nil
}

func (q *Queue) Save() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(q.path), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(q, "", "  ")
	if err != nil {
		return err
	}
	tmp := q.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, q.path)
}

func (q *Queue) Enqueue(op PendingOp) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.Ops = append(q.Ops, op)
}

func (q *Queue) Snapshot() []PendingOp {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]PendingOp, len(q.Ops))
	copy(out, q.Ops)
	return out
}

func (q *Queue) Replace(ops []PendingOp) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.Ops = ops
}
