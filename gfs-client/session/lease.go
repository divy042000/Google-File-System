package session

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"time"
)

const renewBefore = 2 * time.Minute

// capabilityLease refreshes a chunk capability before it expires.
type capabilityLease struct {
	mu       sync.Mutex
	raw      string
	exp      time.Time
	fileID   string
	fileName string
	op       string
	fetch    func(fileID, fileName, op string) (string, error)
}

func newCapabilityLease(raw, fileID, fileName, op string, fetch func(string, string, string) (string, error)) *capabilityLease {
	return &capabilityLease{
		raw:      raw,
		exp:      tokenExpiry(raw),
		fileID:   fileID,
		fileName: fileName,
		op:       op,
		fetch:    fetch,
	}
}

func (l *capabilityLease) current() (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.raw != "" && time.Until(l.exp) > renewBefore {
		return l.raw, nil
	}
	next, err := l.fetch(l.fileID, l.fileName, l.op)
	if err != nil {
		if l.raw != "" && time.Now().Before(l.exp) {
			return l.raw, nil
		}
		return "", err
	}
	l.raw = next
	l.exp = tokenExpiry(next)
	return l.raw, nil
}

func tokenExpiry(raw string) time.Time {
	fallback := time.Now().Add(8 * time.Minute)
	parts := strings.Split(raw, ".")
	if len(parts) < 2 {
		return fallback
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return fallback
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Exp == 0 {
		return fallback
	}
	return time.Unix(claims.Exp, 0)
}
