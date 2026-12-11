package sibackupbroker

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// MaxTTL caps every credential (§14).
const MaxTTL = 12 * time.Hour

// R2 permissions (the `scope` claim of a locally signed credential).
const (
	ScopeReadWrite = "object-read-write"
	ScopeReadOnly  = "object-read-only"
)

// Credential is a minted R2 temporary credential. String redacts the secret
// and the session token.
type Credential struct {
	BucketURL       string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	ExpiresAt       time.Time
}

func (c Credential) String() string {
	return fmt.Sprintf("Credential{BucketURL:%s AccessKeyID:%s SecretAccessKey:[REDACTED] SessionToken:[REDACTED] ExpiresAt:%s}",
		c.BucketURL, c.AccessKeyID, c.ExpiresAt.UTC().Format(time.RFC3339))
}

// GoString keeps %#v from printing the secret too.
func (c Credential) GoString() string { return c.String() }

// Grant is what one credential allows (the §14 table).
type Grant struct {
	Access    Access
	IndexerID uint64
	TTL       time.Duration
}

// Scope is the R2 permission of the grant.
func (g Grant) Scope() string {
	if g.Access == AccessWrite {
		return ScopeReadWrite
	}
	return ScopeReadOnly
}

// Prefixes is the prefix scope of the grant: owner-<id>/ for write, none
// (the whole bucket) for read.
func (g Grant) Prefixes() []string {
	if g.Access == AccessWrite {
		return []string{OwnerPrefix(g.IndexerID)}
	}
	return nil
}

// OwnerPrefix is the backup prefix of an SI owner.
func OwnerPrefix(indexerID uint64) string {
	return "owner-" + strconv.FormatUint(indexerID, 10) + "/"
}

// Minter mints a credential for a grant. LocalSigner is the only
// implementation; a Cloudflare API client is a later option (§14).
type Minter interface {
	Mint(grant Grant, now time.Time) (Credential, error)
}

// LocalSigner mints R2 temporary credentials by local signing with the
// parent token's S3 credentials (Cloudflare R2 "Temporary credentials", local
// signing; validated against R2): an HS256 JWT keyed by the parent Secret
// Access Key; the access key id is the parent's, the secret is the hex
// SHA-256 of the JWT and the session token is base64("jwt/" + JWT).
type LocalSigner struct {
	AccountID         string
	Bucket            string
	ParentAccessKeyID string
	ParentSecret      string
}

// Endpoint is the account's S3 endpoint.
func (s LocalSigner) Endpoint() string { return "https://" + s.host() }

// BucketURL is the bucket URL returned with every credential.
func (s LocalSigner) BucketURL() string { return s.Endpoint() + "/" + s.Bucket }

func (s LocalSigner) host() string { return s.AccountID + ".r2.cloudflarestorage.com" }

// jwtClaims is in the key order of the reference mint(), so the JWT, and with
// it the derived secret and token, match it byte for byte.
type jwtClaims struct {
	Bucket   string    `json:"bucket"`
	Subject  string    `json:"sub"`
	Issuer   string    `json:"iss"`
	Audience string    `json:"aud"`
	IssuedAt int64     `json:"iat"`
	Expiry   int64     `json:"exp"`
	Scope    string    `json:"scope"`
	Paths    *jwtPaths `json:"paths,omitempty"`
}

type jwtPaths struct {
	PrefixPaths []string `json:"prefixPaths"`
	ObjectPaths []string `json:"objectPaths"`
}

// Mint signs a credential for grant valid from now for grant.TTL (capped at
// MaxTTL, whole seconds).
func (s LocalSigner) Mint(grant Grant, now time.Time) (Credential, error) {
	if s.AccountID == "" || s.Bucket == "" || s.ParentAccessKeyID == "" || s.ParentSecret == "" {
		return Credential{}, errors.New("sibackupbroker: local signer is not configured")
	}
	if grant.Access != AccessWrite && grant.Access != AccessRead {
		return Credential{}, fmt.Errorf("sibackupbroker: access %q", grant.Access)
	}
	ttl := min(grant.TTL, MaxTTL)
	seconds := int64(ttl / time.Second)
	if seconds <= 0 {
		return Credential{}, fmt.Errorf("sibackupbroker: ttl %s", grant.TTL)
	}
	iat := now.Unix()
	claims := jwtClaims{
		Bucket: s.Bucket, Subject: s.AccountID, Issuer: s.ParentAccessKeyID, Audience: s.host(),
		IssuedAt: iat, Expiry: iat + seconds, Scope: grant.Scope(),
	}
	if prefixes := grant.Prefixes(); len(prefixes) > 0 {
		claims.Paths = &jwtPaths{PrefixPaths: prefixes, ObjectPaths: []string{}}
	}
	header, err := compactJSON(struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}{"HS256", "JWT"})
	if err != nil {
		return Credential{}, err
	}
	payload, err := compactJSON(claims)
	if err != nil {
		return Credential{}, err
	}
	input := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, []byte(s.ParentSecret))
	mac.Write([]byte(input))
	jwt := input + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	secret := sha256.Sum256([]byte(jwt))
	return Credential{
		BucketURL:       s.BucketURL(),
		AccessKeyID:     s.ParentAccessKeyID,
		SecretAccessKey: hex.EncodeToString(secret[:]),
		SessionToken:    base64.StdEncoding.EncodeToString([]byte("jwt/" + jwt)),
		ExpiresAt:       time.Unix(claims.Expiry, 0).UTC(),
	}, nil
}

// compactJSON is Python's json.dumps(v, separators=(",", ":")) for ASCII
// input: no HTML escaping, no trailing newline.
func compactJSON(v any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buffer.Bytes(), []byte("\n")), nil
}
