package oidc

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var (
	errUnknownKID = errors.New("unknown kid")
	errNoKeys     = errors.New("oidc jwks has no keys")
)

// Verifier checks an external IdP JWT against a cached JWKS document.
// It refreshes that document when a kid is not cached.
type Verifier struct {
	Issuer   string
	Audience string
	JWKSURL  string

	client *http.Client
	mu     sync.RWMutex
	keys   map[string]any
}

func NewVerifier(issuer, audience, jwksURL string) *Verifier {
	return &Verifier{
		Issuer:   strings.TrimSpace(issuer),
		Audience: strings.TrimSpace(audience),
		JWKSURL:  strings.TrimSpace(jwksURL),
		client:   &http.Client{Timeout: 5 * time.Second},
		keys:     map[string]any{},
	}
}

func (v *Verifier) Enabled() bool {
	return v != nil && v.Issuer != "" && v.Audience != "" && v.JWKSURL != ""
}

// Subject validates raw and returns the external sub claim.
// The provider JWKS is fetched on first use and again when the token's kid is not cached.
func (v *Verifier) Subject(raw string) (string, error) {
	if !v.Enabled() {
		return "", fmt.Errorf("oidc is not configured")
	}
	if v.cachedLen() == 0 {
		if err := v.Refresh(); err != nil {
			return "", err
		}
	}
	sub, err := v.parse(raw)
	if err == nil {
		return sub, nil
	}
	kid := tokenKID(raw)
	if kid != "" && !v.hasKID(kid) {
		if rerr := v.Refresh(); rerr != nil {
			return "", err
		}
		return v.parse(raw)
	}
	if retryableKID(err) {
		if rerr := v.Refresh(); rerr != nil {
			return "", err
		}
		return v.parse(raw)
	}
	return "", err
}

func (v *Verifier) cachedLen() int {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return len(v.keys)
}

func (v *Verifier) hasKID(kid string) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	_, ok := v.keys[kid]
	return ok
}

func tokenKID(raw string) string {
	parts := strings.Split(raw, ".")
	if len(parts) < 2 {
		return ""
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return ""
	}
	var hdr struct {
		KID string `json:"kid"`
	}
	if json.Unmarshal(b, &hdr) != nil {
		return ""
	}
	return hdr.KID
}

func (v *Verifier) parse(raw string) (string, error) {
	claims := &jwt.RegisteredClaims{}
	_, err := jwt.ParseWithClaims(raw, claims, v.keyfunc,
		jwt.WithIssuer(v.Issuer),
		jwt.WithAudience(v.Audience),
		jwt.WithValidMethods([]string{"RS256", "RS384", "RS512", "ES256", "ES384", "ES512", "EdDSA"}),
	)
	if err != nil {
		return "", err
	}
	if claims.Subject == "" {
		return "", fmt.Errorf("token missing sub")
	}
	return claims.Subject, nil
}

func (v *Verifier) keyfunc(t *jwt.Token) (any, error) {
	kid, _ := t.Header["kid"].(string)
	v.mu.RLock()
	defer v.mu.RUnlock()
	if len(v.keys) == 0 {
		return nil, errNoKeys
	}
	if kid != "" {
		pub, ok := v.keys[kid]
		if !ok {
			return nil, fmt.Errorf("%w %q", errUnknownKID, kid)
		}
		return pub, nil
	}
	if len(v.keys) == 1 {
		for _, pub := range v.keys {
			return pub, nil
		}
	}
	return nil, errUnknownKID
}

func (v *Verifier) Refresh() error {
	if v.JWKSURL == "" {
		return fmt.Errorf("oidc jwks url is empty")
	}
	resp, err := v.client.Get(v.JWKSURL)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("oidc jwks status %d", resp.StatusCode)
	}
	next, err := parseJWKS(body)
	if err != nil {
		return err
	}
	v.mu.Lock()
	v.keys = next
	v.mu.Unlock()
	return nil
}

func retryableKID(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, errUnknownKID) || errors.Is(err, errNoKeys) ||
		strings.Contains(err.Error(), errUnknownKID.Error()) ||
		strings.Contains(err.Error(), errNoKeys.Error())
}

type jwkDoc struct {
	Keys []jwk `json:"keys"`
}

type jwk struct {
	KTY string `json:"kty"`
	KID string `json:"kid"`
	Use string `json:"use"`
	CRV string `json:"crv"`
	N   string `json:"n"`
	E   string `json:"e"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func parseJWKS(body []byte) (map[string]any, error) {
	var doc jwkDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, err
	}
	out := map[string]any{}
	for i, k := range doc.Keys {
		if k.Use == "enc" {
			continue
		}
		pub, err := k.public()
		if err != nil {
			continue
		}
		kid := k.KID
		if kid == "" {
			kid = fmt.Sprintf("#%d", i)
		}
		out[kid] = pub
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("oidc jwks contained no verification keys")
	}
	return out, nil
}

func (k jwk) public() (any, error) {
	switch k.KTY {
	case "RSA":
		return parseRSA(k.N, k.E)
	case "EC":
		return parseEC(k.CRV, k.X, k.Y)
	case "OKP":
		return parseOKP(k.CRV, k.X)
	default:
		return nil, fmt.Errorf("unsupported key type %s", k.KTY)
	}
}

func parseRSA(nB64, eB64 string) (*rsa.PublicKey, error) {
	nb, err := decodeB64(nB64)
	if err != nil {
		return nil, err
	}
	eb, err := decodeB64(eB64)
	if err != nil {
		return nil, err
	}
	if len(nb) == 0 || len(eb) == 0 {
		return nil, fmt.Errorf("rsa key is incomplete")
	}
	e := 0
	for _, b := range eb {
		e = e<<8 | int(b)
	}
	if e < 2 {
		return nil, fmt.Errorf("bad rsa exponent")
	}
	return &rsa.PublicKey{N: new(big.Int).SetBytes(nb), E: e}, nil
}

func parseEC(crv, xB64, yB64 string) (*ecdsa.PublicKey, error) {
	var curve elliptic.Curve
	switch crv {
	case "P-256":
		curve = elliptic.P256()
	case "P-384":
		curve = elliptic.P384()
	case "P-521":
		curve = elliptic.P521()
	default:
		return nil, fmt.Errorf("unsupported curve %s", crv)
	}
	xb, err := decodeB64(xB64)
	if err != nil {
		return nil, err
	}
	yb, err := decodeB64(yB64)
	if err != nil {
		return nil, err
	}
	pub := &ecdsa.PublicKey{
		Curve: curve,
		X:     new(big.Int).SetBytes(xb),
		Y:     new(big.Int).SetBytes(yb),
	}
	if !curve.IsOnCurve(pub.X, pub.Y) {
		return nil, fmt.Errorf("ec point is not on the curve")
	}
	return pub, nil
}

func parseOKP(crv, xB64 string) (ed25519.PublicKey, error) {
	if crv != "Ed25519" {
		return nil, fmt.Errorf("unsupported okp curve %s", crv)
	}
	raw, err := decodeB64(xB64)
	if err != nil {
		return nil, err
	}
	if len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("bad ed25519 key")
	}
	return ed25519.PublicKey(raw), nil
}

func decodeB64(s string) ([]byte, error) {
	if s == "" {
		return nil, fmt.Errorf("empty key material")
	}
	for _, enc := range []*base64.Encoding{
		base64.RawURLEncoding,
		base64.URLEncoding,
		base64.RawStdEncoding,
		base64.StdEncoding,
	} {
		if b, err := enc.DecodeString(s); err == nil {
			return b, nil
		}
	}
	return nil, fmt.Errorf("key material is not base64")
}
