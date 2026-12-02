package server

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc/metadata"
)

const tokenIssuer = "shardfs-auth"

type tokenClaims struct {
	jwt.RegisteredClaims
	FileID      string   `json:"file_id"`
	Op          string   `json:"op"`
	ChunkHashes []string `json:"chunk_hashes,omitempty"`
	Typ         string   `json:"typ"`
}

type keyCache struct {
	url    string
	client *http.Client
	mu     sync.RWMutex
	keys   map[string]ed25519.PublicKey
	at     time.Time
}

func newKeyCache() *keyCache {
	return &keyCache{
		url:    os.Getenv("AUTH_JWKS_URL"),
		client: &http.Client{Timeout: 5 * time.Second},
		keys:   map[string]ed25519.PublicKey{},
	}
}

var chunkKeys = newKeyCache()

func (c *keyCache) enabled() bool { return c.url != "" }

func (c *keyCache) refresh() error {
	if c.url == "" {
		return nil
	}
	resp, err := c.client.Get(c.url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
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
	c.mu.Lock()
	c.keys = next
	c.at = time.Now()
	c.mu.Unlock()
	return nil
}

func (c *keyCache) public(kid string) (ed25519.PublicKey, error) {
	c.mu.RLock()
	pub := c.keys[kid]
	fresh := time.Since(c.at) < 30*time.Second
	c.mu.RUnlock()
	if pub != nil && fresh {
		return pub, nil
	}
	if err := c.refresh(); err != nil && pub == nil {
		return nil, err
	}
	c.mu.RLock()
	pub = c.keys[kid]
	c.mu.RUnlock()
	if pub == nil {
		return nil, fmt.Errorf("unknown kid %q", kid)
	}
	return pub, nil
}

func incomingFileID(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	vals := md.Get("x-file-id")
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func authorizeCapability(ctx context.Context, op, fileID, chunkHash string) error {
	if !chunkKeys.enabled() {
		return nil
	}
	claims, err := parseBearer(ctx)
	if err != nil {
		return err
	}
	if claims.Typ != "capability" || claims.Op != op {
		return fmt.Errorf("capability does not allow %s", op)
	}
	if fileID == "" || claims.FileID != fileID {
		return fmt.Errorf("capability file_id mismatch")
	}
	if len(claims.ChunkHashes) > 0 {
		if chunkHash == "" || !containsHash(claims.ChunkHashes, chunkHash) {
			return fmt.Errorf("capability chunk_hash mismatch")
		}
	}
	return nil
}

func containsHash(hashes []string, want string) bool {
	for _, h := range hashes {
		if h == want {
			return true
		}
	}
	return false
}

func authorizeService(ctx context.Context) error {
	if !chunkKeys.enabled() {
		return nil
	}
	claims, err := parseBearer(ctx)
	if err != nil {
		return err
	}
	if claims.Typ != "service" {
		return fmt.Errorf("service token required")
	}
	return nil
}

func parseBearer(ctx context.Context) (*tokenClaims, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, fmt.Errorf("missing authorization")
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return nil, fmt.Errorf("missing authorization")
	}
	raw := strings.TrimSpace(vals[0])
	raw = strings.TrimPrefix(raw, "Bearer ")
	raw = strings.TrimPrefix(raw, "bearer ")
	claims := &tokenClaims{}
	_, err := jwt.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		if t.Method != jwt.SigningMethodEdDSA {
			return nil, fmt.Errorf("unexpected alg")
		}
		kid, _ := t.Header["kid"].(string)
		return chunkKeys.public(kid)
	}, jwt.WithIssuer(tokenIssuer), jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}))
	if err != nil {
		return nil, err
	}
	return claims, nil
}

type outgoingTokens struct {
	mu     sync.Mutex
	token  string
	until  time.Time
	client *http.Client
}

func newOutgoingTokens() *outgoingTokens {
	return &outgoingTokens{client: &http.Client{Timeout: 5 * time.Second}}
}

func (o *outgoingTokens) context(ctx context.Context) context.Context {
	tok, err := o.current()
	if err != nil || tok == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
}

func (o *outgoingTokens) current() (string, error) {
	authURL := strings.TrimRight(os.Getenv("AUTH_URL"), "/")
	secret := os.Getenv("SERVICE_CLIENT_SECRET")
	if authURL == "" || secret == "" {
		return "", nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.token != "" && time.Now().Before(o.until) {
		return o.token, nil
	}
	req, err := http.NewRequest(http.MethodPost, authURL+"/v1/service-token", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("X-Service-Secret", secret)
	req.Header.Set("X-Service-Name", os.Getenv("SERVER_ID"))
	resp, err := o.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("service token status %d", resp.StatusCode)
	}
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", err
	}
	ttl := time.Duration(out.ExpiresIn) * time.Second
	if ttl <= 0 {
		ttl = time.Hour
	}
	o.token = out.AccessToken
	o.until = time.Now().Add(ttl - 30*time.Second)
	return o.token, nil
}
