package token

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"auth-server/internal/rbac"

	"github.com/golang-jwt/jwt/v5"
)

const (
	Issuer         = "shardfs-auth"
	TypeAccess     = "access"
	TypeCapability = "capability"
	TypeService    = "service"
	AccessTTL      = 15 * time.Minute
	CapabilityTTL  = 10 * time.Minute
	ServiceTTL     = time.Hour
	// PublicKeyRetention keeps a retired public key in JWKS after it stops signing.
	// It is the longest token TTL: service 1h, which covers access 15m and capability 10m.
	PublicKeyRetention = ServiceTTL
)

type Key struct {
	KID     string
	Private ed25519.PrivateKey
	Public  ed25519.PublicKey
	// Revoked reports whether an access-token jti is revoked.
	// Nil skips the check. Capability and service tokens are not passed here.
	Revoked func(jti string) bool

	mu            sync.Mutex
	path          string
	doc           jwkFile
	now           func() time.Time
	revokedFiles  map[string]time.Time // file_name -> revoke deadline
}

type AccessClaims struct {
	jwt.RegisteredClaims
	Username    string       `json:"username"`
	Permissions []string     `json:"permissions"`
	Resources   []string     `json:"resources"`
	Grants      []rbac.Grant `json:"grants"`
	Typ         string       `json:"typ"`
}

type CapabilityClaims struct {
	jwt.RegisteredClaims
	FileID      string   `json:"file_id"`
	FileName    string   `json:"file_name"`
	Op          string   `json:"op"`
	ChunkHashes []string `json:"chunk_hashes,omitempty"`
	Typ         string   `json:"typ"`
}

type ServiceClaims struct {
	jwt.RegisteredClaims
	Typ string `json:"typ"`
}

type jwkFile struct {
	Keys []storedKey `json:"keys"`
}

type storedKey struct {
	KID     string `json:"kid"`
	Private string `json:"private"`
	// RetainUntil is when a retired public key leaves JWKS. The signing key leaves it empty.
	RetainUntil *time.Time `json:"retain_until,omitempty"`
}

func LoadOrCreate(path string) (*Key, error) {
	k := &Key{path: path}
	b, err := os.ReadFile(path)
	if err == nil {
		if err := json.Unmarshal(b, &k.doc); err != nil {
			return nil, fmt.Errorf("parse signing key: %w", err)
		}
		if !k.doc.hasPrivate() {
			return nil, fmt.Errorf("signing key file is empty")
		}
		k.mu.Lock()
		defer k.mu.Unlock()
		k.pruneLocked()
		if err := k.applySignerLocked(); err != nil {
			return nil, err
		}
		return k, nil
	} else if !os.IsNotExist(err) {
		return nil, err
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	k.doc.Keys = []storedKey{{
		KID:     kidFromPub(pub),
		Private: base64.RawURLEncoding.EncodeToString(priv),
	}}
	if err := k.persistLocked(); err != nil {
		return nil, err
	}
	if err := k.applySignerLocked(); err != nil {
		return nil, err
	}
	return k, nil
}

func (d jwkFile) hasPrivate() bool {
	for _, sk := range d.Keys {
		if sk.KID != "" && sk.Private != "" {
			return true
		}
	}
	return false
}

// Rotate generates a new Ed25519 signing key and keeps every previous public key
// until PublicKeyRetention has passed since that key stopped signing.
func (k *Key) Rotate() (string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.pruneLocked()
	if err := k.applySignerLocked(); err != nil {
		return "", err
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", err
	}
	kid := kidFromPub(pub)
	for n := 0; n < 4 && k.kidTakenLocked(kid); n++ {
		pub, priv, err = ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return "", err
		}
		kid = kidFromPub(pub)
	}
	if k.kidTakenLocked(kid) {
		return "", fmt.Errorf("could not allocate a key id")
	}
	prev := append([]storedKey(nil), k.doc.Keys...)
	until := k.clock().UTC().Add(PublicKeyRetention)
	for i := range k.doc.Keys {
		if k.doc.Keys[i].RetainUntil == nil {
			t := until
			k.doc.Keys[i].RetainUntil = &t
		}
	}
	k.doc.Keys = append([]storedKey{{
		KID:     kid,
		Private: base64.RawURLEncoding.EncodeToString(priv),
	}}, k.doc.Keys...)
	if err := k.persistLocked(); err != nil {
		k.doc.Keys = prev
		_ = k.applySignerLocked()
		return "", err
	}
	if err := k.applySignerLocked(); err != nil {
		return "", err
	}
	return k.KID, nil
}

func (k *Key) JWKS() map[string]any {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.pruneLocked()
	keys := make([]map[string]string, 0, len(k.doc.Keys))
	for _, sk := range k.doc.Keys {
		pub, err := sk.public()
		if err != nil {
			continue
		}
		keys = append(keys, map[string]string{
			"kty": "OKP",
			"crv": "Ed25519",
			"alg": "EdDSA",
			"use": "sig",
			"kid": sk.KID,
			"x":   base64.RawURLEncoding.EncodeToString(pub),
		})
	}
	return map[string]any{"keys": keys}
}

func (k *Key) SignAccess(userID, username string, grants []rbac.Grant) (string, error) {
	perms := unique(func() []string {
		out := make([]string, 0, len(grants))
		for _, g := range grants {
			out = append(out, g.Permission)
		}
		return out
	}())
	resources := unique(func() []string {
		out := make([]string, 0, len(grants))
		for _, g := range grants {
			out = append(out, g.Resource)
		}
		return out
	}())
	jti, err := newJTI()
	if err != nil {
		return "", err
	}
	now := time.Now()
	claims := AccessClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    Issuer,
			Subject:   userID,
			ID:        jti,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(AccessTTL)),
		},
		Username:    username,
		Permissions: perms,
		Resources:   resources,
		Grants:      grants,
		Typ:         TypeAccess,
	}
	return k.sign(claims)
}

func (k *Key) SignCapability(userID, fileID, fileName, op string, chunkHashes ...string) (string, error) {
	return k.SignCapabilityWithChunks(userID, fileID, fileName, op, chunkHashes)
}

// SignCapabilityWithChunks mints a capability optionally bound to chunk content hashes.
func (k *Key) SignCapabilityWithChunks(userID, fileID, fileName, op string, chunkHashes []string) (string, error) {
	now := time.Now()
	claims := CapabilityClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    Issuer,
			Subject:   userID,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(CapabilityTTL)),
		},
		FileID:      fileID,
		FileName:    fileName,
		Op:          op,
		ChunkHashes: unique(chunkHashes),
		Typ:         TypeCapability,
	}
	return k.sign(claims)
}

func (k *Key) SignService(subject string) (string, error) {
	now := time.Now()
	claims := ServiceClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    Issuer,
			Subject:   subject,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(ServiceTTL)),
		},
		Typ: TypeService,
	}
	return k.sign(claims)
}

func (k *Key) sign(claims jwt.Claims) (string, error) {
	k.mu.Lock()
	kid := k.KID
	priv := k.Private
	k.mu.Unlock()
	if len(priv) == 0 {
		return "", fmt.Errorf("no signing key")
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	tok.Header["kid"] = kid
	return tok.SignedString(priv)
}

func (k *Key) ParseAccess(raw string) (*AccessClaims, error) {
	claims := &AccessClaims{}
	if err := k.parse(raw, claims); err != nil {
		return nil, err
	}
	if claims.Typ != TypeAccess {
		return nil, fmt.Errorf("token type %q is not an access token", claims.Typ)
	}
	if claims.ID == "" {
		return nil, fmt.Errorf("access token missing jti")
	}
	if k.Revoked != nil && k.Revoked(claims.ID) {
		return nil, fmt.Errorf("revoked jti %q", claims.ID)
	}
	return claims, nil
}

// ParseCapability accepts a capability signed by any public key still inside the retention window.
func (k *Key) ParseCapability(raw string) (*CapabilityClaims, error) {
	claims := &CapabilityClaims{}
	if err := k.parse(raw, claims); err != nil {
		return nil, err
	}
	if claims.Typ != TypeCapability {
		return nil, fmt.Errorf("token type %q is not a capability", claims.Typ)
	}
	if k.FileRevoked(claims.FileName) {
		return nil, fmt.Errorf("capability for file %q revoked", claims.FileName)
	}
	return claims, nil
}

// RevokeFile marks fileName so subsequent capability parses fail until expiry.
func (k *Key) RevokeFile(fileName string, until time.Time) {
	if k == nil || fileName == "" {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.revokedFiles == nil {
		k.revokedFiles = map[string]time.Time{}
	}
	k.revokedFiles[fileName] = until
}

// FileRevoked reports whether capabilities for fileName are currently revoked.
func (k *Key) FileRevoked(fileName string) bool {
	if k == nil || fileName == "" {
		return false
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	until, ok := k.revokedFiles[fileName]
	if !ok {
		return false
	}
	now := time.Now()
	if k.now != nil {
		now = k.now()
	}
	if now.After(until) {
		delete(k.revokedFiles, fileName)
		return false
	}
	return true
}

func newJTI() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

func (k *Key) parse(raw string, claims jwt.Claims) error {
	_, err := jwt.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		if t.Method != jwt.SigningMethodEdDSA {
			return nil, fmt.Errorf("unexpected signing method %v", t.Header["alg"])
		}
		kid, _ := t.Header["kid"].(string)
		k.mu.Lock()
		defer k.mu.Unlock()
		k.pruneLocked()
		return k.publicForLocked(kid)
	}, jwt.WithIssuer(Issuer), jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}))
	return err
}

func (k *Key) publicForLocked(kid string) (ed25519.PublicKey, error) {
	if kid == "" {
		if len(k.Public) == 0 {
			return nil, fmt.Errorf("no signing key")
		}
		return k.Public, nil
	}
	now := k.clock()
	for _, sk := range k.doc.Keys {
		if sk.KID != kid {
			continue
		}
		if sk.expired(now) {
			return nil, fmt.Errorf("unknown kid %q", kid)
		}
		return sk.public()
	}
	return nil, fmt.Errorf("unknown kid %q", kid)
}

func (sk storedKey) expired(now time.Time) bool {
	return sk.RetainUntil != nil && !now.Before(*sk.RetainUntil)
}

func (sk storedKey) public() (ed25519.PublicKey, error) {
	raw, err := base64.RawURLEncoding.DecodeString(sk.Private)
	if err != nil {
		return nil, fmt.Errorf("decode signing key %s: %w", sk.KID, err)
	}
	if len(raw) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("signing key %s has length %d", sk.KID, len(raw))
	}
	priv := ed25519.PrivateKey(raw)
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("signing key %s public key", sk.KID)
	}
	return pub, nil
}

func (k *Key) pruneLocked() {
	now := k.clock()
	kept := make([]storedKey, 0, len(k.doc.Keys))
	removed := false
	for _, sk := range k.doc.Keys {
		if sk.expired(now) {
			removed = true
			continue
		}
		kept = append(kept, sk)
	}
	if !removed {
		return
	}
	k.doc.Keys = kept
	if err := k.applySignerLocked(); err != nil {
		log.Printf("signing key: %v", err)
	}
	if err := k.persistLocked(); err != nil {
		log.Printf("persist retired signing keys: %v", err)
	}
}

func (k *Key) applySignerLocked() error {
	idx := -1
	for i, sk := range k.doc.Keys {
		if sk.RetainUntil == nil {
			idx = i
			break
		}
	}
	if idx < 0 && len(k.doc.Keys) > 0 {
		idx = 0
	}
	if idx < 0 {
		k.KID, k.Private, k.Public = "", nil, nil
		return fmt.Errorf("no signing key")
	}
	sk := k.doc.Keys[idx]
	raw, err := base64.RawURLEncoding.DecodeString(sk.Private)
	if err != nil {
		return fmt.Errorf("decode signing key: %w", err)
	}
	if len(raw) != ed25519.PrivateKeySize {
		return fmt.Errorf("signing key has length %d", len(raw))
	}
	priv := ed25519.PrivateKey(raw)
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok {
		return fmt.Errorf("signing key public key")
	}
	k.KID = sk.KID
	k.Private = priv
	k.Public = pub
	return nil
}

func (k *Key) kidTakenLocked(kid string) bool {
	for _, sk := range k.doc.Keys {
		if sk.KID == kid {
			return true
		}
	}
	return false
}

func (k *Key) clock() time.Time {
	if k.now != nil {
		return k.now()
	}
	return time.Now()
}

func (k *Key) persistLocked() error {
	if k.path == "" {
		return fmt.Errorf("signing key path is empty")
	}
	b, err := json.MarshalIndent(k.doc, "", "  ")
	if err != nil {
		return err
	}
	return replaceFile(k.path, b)
}

func replaceFile(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err == nil {
		return nil
	}
	if err := os.Remove(path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		if werr := os.WriteFile(path, data, 0600); werr != nil {
			return err
		}
		_ = os.Remove(tmp)
	}
	return nil
}

func kidFromPub(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:8])
}

func unique(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}
