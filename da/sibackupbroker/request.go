// Package sibackupbroker is the si-backup credential broker
// (cmd/si-backup-broker): it verifies a credential request signed by an SI
// indexer's key, checks the signer against IndexerRegistry, the static SI
// owner allowlist, the owner's storage quota and a per-indexer rate limit,
// and mints short-lived Cloudflare R2 temporary credentials by local signing.
//
// Design: internal design doc "si-backup R2 migration" (2026-11-16), D2 and
// §14 (the binding implementation contract). The D2 and §14 references in
// this package point there.
package sibackupbroker

import (
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/sentioxyz/da-store/da/internal/es256k"
)

// Purpose is the purpose claim of a credential request.
const Purpose = "si-backup-credential-v1"

// MaxSkew bounds |now - iat| of a request, and is the nonce replay window.
const MaxSkew = 5 * time.Minute

// MaxRequestBytes bounds the compact JWS of a request.
const MaxRequestBytes = 4 << 10

// Access is the kind of credential asked for.
type Access string

// The two accesses of §14.
const (
	AccessWrite Access = "write"
	AccessRead  Access = "read"
)

// Reason codes of §14, returned as {"error":"<code>"} and used as the
// outcome label of the decision metric.
const (
	CodeMalformed           = "malformed"
	CodePurpose             = "purpose"
	CodeNetwork             = "network"
	CodeSkew                = "skew"
	CodeReplay              = "replay"
	CodeNotSigner           = "not_signer"
	CodeInactive            = "inactive"
	CodeNotSIOwner          = "not_si_owner"
	CodeQuota               = "quota"
	CodeRateLimited         = "rate_limited"
	CodeRegistryUnavailable = "registry_unavailable"
	// OutcomeMinted is the metric outcome of a credential handed out.
	OutcomeMinted = "minted"
	// OutcomeInternal is the metric outcome of a minting failure (never
	// expected: local signing only fails on a misconfigured key).
	OutcomeInternal = "internal"
)

// Claims is the request payload, keys in the §14 order:
//
//	{"purpose":"si-backup-credential-v1","network_id":"<string>","indexer_id":2,
//	 "access":"write","iat":1731234567,"nonce":"<32 lowercase hex>"}
type Claims struct {
	Purpose   string `json:"purpose"`
	NetworkID string `json:"network_id"`
	IndexerID uint64 `json:"indexer_id"`
	Access    Access `json:"access"`
	IssuedAt  int64  `json:"iat"`
	Nonce     string `json:"nonce"`
}

// wireClaims decodes Claims with every field required: a missing key is
// malformed rather than a zero value (indexer 0 is a valid id).
type wireClaims struct {
	Purpose   *string `json:"purpose"`
	NetworkID *string `json:"network_id"`
	IndexerID *uint64 `json:"indexer_id"`
	Access    *Access `json:"access"`
	IssuedAt  *int64  `json:"iat"`
	Nonce     *string `json:"nonce"`
}

// Sign returns the compact JWS of claims. It is the reference signer for
// tests and for the sentio-node signer endpoint to match.
func Sign(key *secp256k1.PrivateKey, claims Claims) (string, error) {
	return es256k.Sign(key, claims)
}

// Error is a refused request with a §14 reason code.
type Error struct {
	Code   string
	Detail string
}

func (e *Error) Error() string { return "credential request " + e.Code + ": " + e.Detail }

// Verified is a request whose signature, purpose, network, freshness and
// nonce passed. Signer is the recovered address (lowercase 0x + 40 hex).
type Verified struct {
	Claims Claims
	Signer string
}

var noncePattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// Verifier checks the request JWS (D2 step 1). The nonce set is in memory:
// a replay inside the window could only mint another credential for the same
// identity, so a restart losing it is acceptable (D2).
type Verifier struct {
	networkID string
	now       func() time.Time

	mu         sync.Mutex
	nonces     map[string]nonceEntry
	perIndexer map[uint64]int // live nonces per indexer
	nextPrune  time.Time
}

type nonceEntry struct {
	until     time.Time // end of the nonce's replay window
	indexerID uint64
}

// MaxLiveNoncesPerIndexer bounds the replay set per indexer: within one
// replay window (iat + MaxSkew, so at most 2*MaxSkew of requests) a legitimate
// indexer sends a handful of requests; beyond this many, Commit refuses with
// CodeRateLimited instead of growing the set.
const MaxLiveNoncesPerIndexer = 64

// pruneInterval spaces full scans of the replay set, so Commit is O(1)
// amortized instead of scanning the whole set on every request.
const pruneInterval = 30 * time.Second

// NewVerifier returns a verifier for networkID; now nil selects time.Now.
func NewVerifier(networkID string, now func() time.Time) *Verifier {
	if now == nil {
		now = time.Now
	}
	return &Verifier{networkID: networkID, now: now, nonces: map[string]nonceEntry{}, perIndexer: map[uint64]int{}}
}

// Verify checks token. It does not record the nonce: Commit does, once the
// signer is known to be a registered indexer, so unauthenticated requests
// cannot fill the nonce set. Errors are *Error; with a refusal other than
// CodeMalformed the returned claims are decoded but not to be trusted.
func (v *Verifier) Verify(token string) (Verified, error) {
	payloadJSON, signer, err := es256k.Recover(token, MaxRequestBytes)
	if err != nil {
		return Verified{}, &Error{Code: CodeMalformed, Detail: es256k.Detail(err)}
	}
	var wire wireClaims
	if err := es256k.StrictUnmarshal(payloadJSON, &wire); err != nil {
		return Verified{}, &Error{Code: CodeMalformed, Detail: "payload: " + err.Error()}
	}
	if wire.Purpose == nil || wire.NetworkID == nil || wire.IndexerID == nil || wire.Access == nil ||
		wire.IssuedAt == nil || wire.Nonce == nil {
		return Verified{}, &Error{Code: CodeMalformed, Detail: "payload: a required claim is missing"}
	}
	claims := Claims{
		Purpose: *wire.Purpose, NetworkID: *wire.NetworkID, IndexerID: *wire.IndexerID,
		Access: *wire.Access, IssuedAt: *wire.IssuedAt, Nonce: *wire.Nonce,
	}
	if claims.Access != AccessWrite && claims.Access != AccessRead {
		return Verified{}, &Error{Code: CodeMalformed, Detail: fmt.Sprintf("access %q", claims.Access)}
	}
	if !noncePattern.MatchString(claims.Nonce) {
		return Verified{}, &Error{Code: CodeMalformed, Detail: "nonce must be 32 lowercase hex digits"}
	}
	// From here on the claims are well-formed: return them with a refusal,
	// so the decision log names the claimed indexer and access.
	partial := Verified{Claims: claims, Signer: signer}
	if claims.Purpose != Purpose {
		return partial, &Error{Code: CodePurpose, Detail: fmt.Sprintf("purpose %q", claims.Purpose)}
	}
	if claims.NetworkID != v.networkID {
		return partial, &Error{Code: CodeNetwork, Detail: fmt.Sprintf("network_id %q", claims.NetworkID)}
	}
	now := v.now()
	skew := now.Sub(time.Unix(claims.IssuedAt, 0))
	if skew < -MaxSkew || skew > MaxSkew {
		return partial, &Error{Code: CodeSkew, Detail: fmt.Sprintf("iat is %s from the broker clock (max %s)", skew.Round(time.Second), MaxSkew)}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.seenLocked(claims.Nonce, now) {
		return partial, &Error{Code: CodeReplay, Detail: "nonce already used"}
	}
	return partial, nil
}

// Commit records the nonce of a verified request, failing with CodeReplay if
// a concurrent request committed it first, and with CodeRateLimited if the
// indexer already holds MaxLiveNoncesPerIndexer live nonces.
func (v *Verifier) Commit(verified Verified) error {
	now := v.now()
	id := verified.Claims.IndexerID
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.seenLocked(verified.Claims.Nonce, now) {
		return &Error{Code: CodeReplay, Detail: "nonce already used"}
	}
	if !now.Before(v.nextPrune) || v.perIndexer[id] >= MaxLiveNoncesPerIndexer {
		v.pruneLocked(now)
	}
	if v.perIndexer[id] >= MaxLiveNoncesPerIndexer {
		return &Error{Code: CodeRateLimited, Detail: "too many requests within the replay window"}
	}
	if old, ok := v.nonces[verified.Claims.Nonce]; ok {
		// Expired but not yet pruned: drop its count before reuse.
		v.dropLocked(verified.Claims.Nonce, old)
	}
	// The request passes the skew check until iat + MaxSkew.
	v.nonces[verified.Claims.Nonce] = nonceEntry{until: time.Unix(verified.Claims.IssuedAt, 0).Add(MaxSkew), indexerID: id}
	v.perIndexer[id]++
	return nil
}

func (v *Verifier) seenLocked(nonce string, now time.Time) bool {
	e, ok := v.nonces[nonce]
	return ok && !now.After(e.until)
}

func (v *Verifier) dropLocked(nonce string, e nonceEntry) {
	delete(v.nonces, nonce)
	if v.perIndexer[e.indexerID]--; v.perIndexer[e.indexerID] <= 0 {
		delete(v.perIndexer, e.indexerID)
	}
}

// pruneLocked removes expired nonces. The set holds at most
// MaxLiveNoncesPerIndexer live nonces per allowlisted indexer (Commit runs
// only after the allowlist check), so a scan is bounded.
func (v *Verifier) pruneLocked(now time.Time) {
	for nonce, e := range v.nonces {
		if now.After(e.until) {
			v.dropLocked(nonce, e)
		}
	}
	v.nextPrune = now.Add(pruneInterval)
}
