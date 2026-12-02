package jwks

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	Issuer = "shardfs-auth"
	// RefreshInterval is how long a JWKS or revocation snapshot is reused.
	RefreshInterval = 30 * time.Second
)

type Grant struct {
	Permission string `json:"permission"`
	Resource   string `json:"resource"`
}

type AccessClaims struct {
	jwt.RegisteredClaims
	Username    string  `json:"username"`
	Permissions []string `json:"permissions"`
	Resources   []string `json:"resources"`
	Grants      []Grant `json:"grants"`
	Typ         string  `json:"typ"`
}

type Cache struct {
	url      string
	revURL   string
	client   *http.Client
	mu       sync.RWMutex
	revMu    sync.Mutex
	keys     map[string]ed25519.PublicKey
	revoked  map[string]struct{}
	revokedAt time.Time
	attemptAt time.Time
}

func New(url string) *Cache {
	return &Cache{url: url, client: &http.Client{Timeout: 5 * time.Second}, keys: map[string]ed25519.PublicKey{}}
}

func (c *Cache) Refresh() error {
	resp, err := c.client.Get(c.url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("jwks status %d", resp.StatusCode)
	}
	var doc struct {
		Keys []struct {
			KTY string `json:"kty"`
			CRV string `json:"crv"`
			KID string `json:"kid"`
			X   string `json:"x"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return err
	}
	next := map[string]ed25519.PublicKey{}
	for _, k := range doc.Keys {
		if k.KTY != "OKP" || k.CRV != "Ed25519" || k.KID == "" {
			continue
		}
		raw, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil || len(raw) != ed25519.PublicKeySize {
			continue
		}
		next[k.KID] = ed25519.PublicKey(raw)
	}
	if len(next) == 0 {
		return fmt.Errorf("jwks contained no Ed25519 keys")
	}
	c.mu.Lock()
	c.keys = next
	c.mu.Unlock()
	return nil
}

func (c *Cache) ParseAccess(raw string) (*AccessClaims, error) {
	claims, err := c.parse(raw)
	if err != nil {
		if rerr := c.Refresh(); rerr == nil {
			claims, err = c.parse(raw)
		}
	}
	if err != nil {
		return nil, err
	}
	if claims.Typ != "access" {
		return nil, fmt.Errorf("token type %q is not an access token", claims.Typ)
	}
	if err := c.checkRevocation(claims.ID); err != nil {
		return nil, err
	}
	return claims, nil
}

func (c *Cache) parse(raw string) (*AccessClaims, error) {
	claims := &AccessClaims{}
	_, err := jwt.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		if t.Method != jwt.SigningMethodEdDSA {
			return nil, fmt.Errorf("unexpected alg %v", t.Header["alg"])
		}
		kid, _ := t.Header["kid"].(string)
		c.mu.RLock()
		pub := c.keys[kid]
		c.mu.RUnlock()
		if pub == nil {
			return nil, fmt.Errorf("unknown kid %q", kid)
		}
		return pub, nil
	}, jwt.WithIssuer(Issuer), jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}))
	if err != nil {
		return nil, err
	}
	return claims, nil
}
