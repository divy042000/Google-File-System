package jwks

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// SetRevocationURL is the auth server's GET /v1/auth/revocations endpoint.
// It must be set before serving traffic. An empty URL treats the list as empty.
func (c *Cache) SetRevocationURL(url string) {
	c.revURL = url
}

// RefreshRevocations replaces the cached set of unexpired revoked access-token
// jti values. A failed refresh keeps the previous snapshot.
func (c *Cache) RefreshRevocations() error {
	if c.revURL == "" {
		c.mu.Lock()
		if c.revoked == nil {
			c.revoked = map[string]struct{}{}
		}
		c.revokedAt = time.Now()
		c.attemptAt = time.Time{}
		c.mu.Unlock()
		return nil
	}
	resp, err := c.client.Get(c.revURL)
	if err != nil {
		c.noteRevocationFailure()
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		c.noteRevocationFailure()
		return err
	}
	if resp.StatusCode != http.StatusOK {
		c.noteRevocationFailure()
		return fmt.Errorf("revocations status %d", resp.StatusCode)
	}
	var doc struct {
		JTIs []string `json:"jtis"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		c.noteRevocationFailure()
		return err
	}
	next := make(map[string]struct{}, len(doc.JTIs))
	for _, jti := range doc.JTIs {
		if jti != "" {
			next[jti] = struct{}{}
		}
	}
	c.mu.Lock()
	c.revoked = next
	c.revokedAt = time.Now()
	c.attemptAt = time.Time{}
	c.mu.Unlock()
	return nil
}

// checkRevocation rejects access tokens whose jti is in the cached revocation
// list. Capability and service tokens never reach this check.
//
// A jti that is not in the snapshot is refreshed once before it can be
// rejected, the same way an unknown kid refreshes JWKS once. The snapshot is
// reused for RefreshInterval so ordinary requests do not call the auth server.
func (c *Cache) checkRevocation(jti string) error {
	if jti == "" {
		return fmt.Errorf("access token missing jti")
	}
	if c.isRevoked(jti) {
		return fmt.Errorf("revoked jti %q", jti)
	}
	if c.hasFreshSnapshot() {
		return nil
	}
	if !c.recentFailure() {
		c.revMu.Lock()
		if !c.hasFreshSnapshot() && !c.recentFailure() {
			_ = c.RefreshRevocations()
		}
		c.revMu.Unlock()
	}
	if c.isRevoked(jti) {
		return fmt.Errorf("revoked jti %q", jti)
	}
	if !c.hasSnapshot() {
		return fmt.Errorf("revocation list unavailable")
	}
	return nil
}

func (c *Cache) isRevoked(jti string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.revoked == nil {
		return false
	}
	_, ok := c.revoked[jti]
	return ok
}

func (c *Cache) hasSnapshot() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return !c.revokedAt.IsZero()
}

func (c *Cache) hasFreshSnapshot() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return !c.revokedAt.IsZero() && time.Since(c.revokedAt) < RefreshInterval
}

func (c *Cache) recentFailure() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.attemptAt.IsZero() || time.Since(c.attemptAt) >= RefreshInterval {
		return false
	}
	return c.revokedAt.IsZero() || c.attemptAt.After(c.revokedAt)
}

func (c *Cache) noteRevocationFailure() {
	c.mu.Lock()
	c.attemptAt = time.Now()
	c.mu.Unlock()
}
