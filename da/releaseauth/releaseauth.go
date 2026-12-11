// Package releaseauth verifies the authority slot of ReleasePins
// (arbiter-proto da.proto ReleasePinsRequest.authority_jws): an ES256K
// compact JWS by an Arbiter authority key whose payload binds one pin key:
//
//	{"purpose":"arbiter-payload-release","cmd_hash":"0x…","iat":1731234567,
//	 "release_seq":12}
//
// cmd_hash is CanonicalDigest("arbiter-payload-release-v1", KeyBody), the
// integrity layer's single hashing profile (housegate pkg/replay), so a token
// authorises the release of exactly one key. The signer must recover to an
// address on the store's authority list and iat must be within the allowed
// skew of the store clock.
//
// release_seq is the anti-replay sequence. The store keeps a watermark per
// pin key in the pin record (da/core ReleaseGuard): a token whose release_seq
// is not above the key's watermark is stale, except the byte-identical token
// last accepted for that key (identical retry). The Arbiter leader signs
// release_seq = raft_term << 32 | counter. testdata/arbiter_payload_release_vectors.json
// is a copy of the Arbiter's (arbiter-core authority) release-token vectors,
// verified here byte for byte.
package releaseauth

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/sentioxyz/da-store/da/internal/es256k"
)

// Purpose is the purpose claim of a release token.
const Purpose = "arbiter-payload-release"

// Domain is the CanonicalDigest domain of the released key.
const Domain = "arbiter-payload-release-v1"

// canonicalProfile is the prefix of housegate's single canonical hashing
// profile ("housegate-replay-mvp-v0").
const canonicalProfile = "housegate-replay-mvp-v0:"

// DefaultMaxSkew bounds |now - iat|.
const DefaultMaxSkew = 5 * time.Minute

const maxTokenBytes = 4 << 10

// KeyBody is the canonical form of a PinKey that cmd_hash binds. Purpose is
// the PinPurpose enum number.
type KeyBody struct {
	HolderID string `json:"holder_id"`
	Purpose  int32  `json:"purpose"`
	ScopeKey string `json:"scope_key"`
}

// Claims is the payload of a release token. The context fields mirror the
// Arbiter's command tokens (authority.JWSCommandPayload) and are accepted
// but not checked.
type Claims struct {
	Purpose    string  `json:"purpose"`
	CmdHash    string  `json:"cmd_hash"`
	IssuedAt   int64   `json:"iat"`
	ReleaseSeq *uint64 `json:"release_seq,omitempty"`

	NetworkID         string  `json:"network_id,omitempty"`
	GenesisSnapshotID string  `json:"genesis_snapshot_id,omitempty"`
	AuthorityEpoch    *uint64 `json:"authority_epoch,omitempty"`
}

// CanonicalDigest reproduces housegate pkg/replay.CanonicalDigest: SHA-256
// over "housegate-replay-mvp-v0:" + domain + 0x00 + the encoding/json
// encoding of v, as 0x-prefixed hex. testdata/canonical_digest_vectors.json
// pins it to the reference implementation.
func CanonicalDigest(domain string, v any) (string, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("releaseauth: canonicalize %s: %w", domain, err)
	}
	payload := make([]byte, 0, len(canonicalProfile)+len(domain)+1+len(body))
	payload = append(payload, canonicalProfile...)
	payload = append(payload, domain...)
	payload = append(payload, 0)
	payload = append(payload, body...)
	sum := sha256.Sum256(payload)
	return "0x" + hex.EncodeToString(sum[:]), nil
}

// KeyHash is the cmd_hash a token for key must carry.
func KeyHash(key KeyBody) string {
	digest, err := CanonicalDigest(Domain, key)
	if err != nil {
		// A struct of strings and an int32 always marshals.
		panic(err)
	}
	return digest
}

// Sign produces a release token for claims. It is the reference signer for
// tests and for the Arbiter implementation to match.
func Sign(key *secp256k1.PrivateKey, claims Claims) (string, error) {
	return es256k.Sign(key, claims)
}

// Verification results, used as metric label values.
const (
	ResultOK             = "ok"
	ResultMissing        = "missing"
	ResultMalformed      = "malformed"
	ResultWrongPurpose   = "wrong_purpose"
	ResultDigestMismatch = "digest_mismatch"
	ResultNotAllowed     = "not_allowed"
	ResultStale          = "stale"
	// ResultUnavailable: a followed authority list (Arbiter consensus
	// history) is not loaded yet.
	ResultUnavailable = "unavailable"
	// Results of the release_seq watermark check, after Verify succeeded.
	ResultSeqMissing     = "seq_missing"
	ResultSeqStale       = "seq_stale"
	ResultIdenticalRetry = "identical_retry"
)

// TokenHash identifies a token for the identical-retry exception: the
// lowercase hex SHA-256 of its compact form.
func TokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// Error is a verification failure with a bounded result.
type Error struct {
	Result string
	Detail string
}

func (e *Error) Error() string { return "release token " + e.Result + ": " + e.Detail }

// Verified is an accepted token.
type Verified struct {
	// Signer is the recovered authority address.
	Signer string
	// ReleaseSeq is the token's release_seq, if any. Verify does not compare
	// it with the watermark; the lifecycle engine does.
	ReleaseSeq *uint64
}

var addressPattern = regexp.MustCompile(`^0x[0-9a-f]{40}$`)

// Verifier checks release tokens against an authority list: fixed
// (NewVerifier, --release-authority-addresses) or installed by a follower of
// the Arbiter's committed operational set (NewPendingVerifier, SetAuthorities).
type Verifier struct {
	mu          sync.RWMutex
	authorities map[string]bool // nil while pending
	maxSkew     time.Duration
	now         func() time.Time
}

// ParseAddresses parses a comma-separated list of authority addresses;
// blanks are ignored and mixed case is lowered.
func ParseAddresses(raw string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, field := range strings.Split(raw, ",") {
		address := strings.ToLower(strings.TrimSpace(field))
		if address == "" {
			continue
		}
		if !addressPattern.MatchString(address) {
			return nil, fmt.Errorf("releaseauth: %q is not a 0x + 40 hex address", strings.TrimSpace(field))
		}
		if !seen[address] {
			seen[address] = true
			out = append(out, address)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("releaseauth: no authority address")
	}
	return out, nil
}

// NewVerifier returns a verifier for addresses (lowercase 0x + 40 hex).
// maxSkew <= 0 selects DefaultMaxSkew.
func NewVerifier(addresses []string, maxSkew time.Duration) (*Verifier, error) {
	authorities, err := authoritySet(addresses)
	if err != nil {
		return nil, err
	}
	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	return &Verifier{authorities: authorities, maxSkew: maxSkew, now: time.Now}, nil
}

// NewPendingVerifier returns a verifier without an authority list: every
// token is ResultUnavailable until SetAuthorities installs one.
func NewPendingVerifier(maxSkew time.Duration) *Verifier {
	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	return &Verifier{maxSkew: maxSkew, now: time.Now}
}

// SetAuthorities replaces the authority list. An empty or invalid list is
// refused and the current one kept: an empty list would refuse every release.
func (v *Verifier) SetAuthorities(addresses []string) error {
	authorities, err := authoritySet(addresses)
	if err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.authorities = authorities
	return nil
}

// Ready reports whether an authority list is installed.
func (v *Verifier) Ready() bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.authorities != nil
}

// Authorities returns the installed list, sorted (nil while pending).
func (v *Verifier) Authorities() []string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.authorities == nil {
		return nil
	}
	out := make([]string, 0, len(v.authorities))
	for address := range v.authorities {
		out = append(out, address)
	}
	slices.Sort(out)
	return out
}

// Authorized reports whether address (lowercase 0x + 40 hex) is on the
// installed list; ready is false while pending. Archive put tokens
// (da/writeauth VerifyArchive) are checked against the same list as
// release tokens through it.
func (v *Verifier) Authorized(address string) (authorized, ready bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.authorities == nil {
		return false, false
	}
	return v.authorities[address], true
}

func authoritySet(addresses []string) (map[string]bool, error) {
	if len(addresses) == 0 {
		return nil, errors.New("releaseauth: no authority address")
	}
	authorities := make(map[string]bool, len(addresses))
	for _, address := range addresses {
		if !addressPattern.MatchString(address) {
			return nil, fmt.Errorf("releaseauth: authority %q must be lowercase 0x + 40 hex", address)
		}
		authorities[address] = true
	}
	return authorities, nil
}

// Verify checks token for the release of key. Errors are *Error.
func (v *Verifier) Verify(token string, key KeyBody) (Verified, error) {
	if token == "" {
		return Verified{}, &Error{Result: ResultMissing, Detail: "authority_jws is empty"}
	}
	payloadJSON, signer, err := es256k.Recover(token, maxTokenBytes)
	if err != nil {
		return Verified{}, &Error{Result: ResultMalformed, Detail: es256k.Detail(err)}
	}
	var claims Claims
	if err := es256k.StrictUnmarshal(payloadJSON, &claims); err != nil {
		return Verified{}, &Error{Result: ResultMalformed, Detail: "payload: " + err.Error()}
	}
	if claims.Purpose != Purpose {
		return Verified{}, &Error{Result: ResultWrongPurpose, Detail: fmt.Sprintf("purpose %q", claims.Purpose)}
	}
	if want := KeyHash(key); claims.CmdHash != want {
		return Verified{}, &Error{Result: ResultDigestMismatch, Detail: fmt.Sprintf("cmd_hash %q does not bind this key under %s", claims.CmdHash, Domain)}
	}
	v.mu.RLock()
	authorities := v.authorities
	v.mu.RUnlock()
	if authorities == nil {
		return Verified{}, &Error{Result: ResultUnavailable, Detail: "the release authority list is not loaded yet (following the Arbiter's consensus history)"}
	}
	if !authorities[signer] {
		return Verified{}, &Error{Result: ResultNotAllowed, Detail: fmt.Sprintf("signer %s is not an authority", signer)}
	}
	skew := v.now().Sub(time.Unix(claims.IssuedAt, 0))
	if skew < -v.maxSkew || skew > v.maxSkew {
		return Verified{}, &Error{Result: ResultStale, Detail: fmt.Sprintf("iat is %s from the store clock (max %s)", skew.Round(time.Second), v.maxSkew)}
	}
	return Verified{Signer: signer, ReleaseSeq: claims.ReleaseSeq}, nil
}
