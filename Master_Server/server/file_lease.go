package server

import (
	"fmt"
	"sync"
	"time"
)

// FileWriteLease is a short-lived exclusive write lock for a file path.
type FileWriteLease struct {
	FileName  string
	ClientID  string
	DeviceID  string
	ExpiresAt time.Time
	Version   int32
}

type fileLeaseTable struct {
	mu     sync.Mutex
	byPath map[string]FileWriteLease
}

func newFileLeaseTable() *fileLeaseTable {
	return &fileLeaseTable{byPath: map[string]FileWriteLease{}}
}

func (t *fileLeaseTable) Acquire(fileName, clientID, deviceID string, ttl time.Duration) (FileWriteLease, error) {
	if t == nil {
		return FileWriteLease{}, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if cur, ok := t.byPath[fileName]; ok && cur.ExpiresAt.After(now) {
		sameClient := cur.ClientID == clientID
		sameDevice := deviceID != "" && cur.DeviceID == deviceID
		if !sameClient && !sameDevice {
			return FileWriteLease{}, fmt.Errorf("write lease held by %s device=%s until %s", cur.ClientID, cur.DeviceID, cur.ExpiresAt.UTC().Format(time.RFC3339))
		}
	}
	ver := int32(1)
	if cur, ok := t.byPath[fileName]; ok {
		ver = cur.Version + 1
	}
	lease := FileWriteLease{
		FileName:  fileName,
		ClientID:  clientID,
		DeviceID:  deviceID,
		ExpiresAt: now.Add(ttl),
		Version:   ver,
	}
	t.byPath[fileName] = lease
	return lease, nil
}

func (t *fileLeaseTable) Release(fileName, clientID string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	cur, ok := t.byPath[fileName]
	if !ok {
		return
	}
	if clientID == "" || cur.ClientID == clientID {
		delete(t.byPath, fileName)
	}
}

func (t *fileLeaseTable) CurrentVersion(fileName string) int32 {
	if t == nil {
		return 1
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if cur, ok := t.byPath[fileName]; ok {
		return cur.Version
	}
	return 1
}
