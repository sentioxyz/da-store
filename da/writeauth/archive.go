package writeauth

// Archive put tokens. From arbiter v0.18.16 the Arbiter
// leader archives pruned consensus history to the payload store and pins
// each archive object under PIN_PURPOSE_ARCHIVE. The Arbiter is not an
// si_indexers writer, so it carries a second put-token kind, in the same
// metadata key and the same ES256K compact JWS, signed by an Arbiter
// authority key (the list ReleasePins verifies against, static or followed):
//
//	{"purpose":"da-archive-put-v1","network_id":"…","holder_id":"arbiter",
//	 "pin_purpose":3,"scope_key":"history:<network_id>:<through_block_seq>",
//	 "payload_hash":"0x…","payload_length":123,"iat":1731234567}
//
// The token is scoped to the network's history archives (holder arbiter,
// ARCHIVE pins, a "history:<network>:<positive decimal>" scope) and binds the
// put's content like da-put-v1, so a captured token authorises only a re-put
// of the same bytes. testdata/arbiter_archive_put_vectors.json is a copy of
// the Arbiter's (arbiter-core authority) archive put vectors, verified here
// byte for byte.

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/sentioxyz/da-store/da/internal/es256k"
)

// ArchivePurpose is the purpose claim of an archive put token.
const ArchivePurpose = "da-archive-put-v1"

// ArchiveHolderID is the only pin holder an archive put token may name.
const ArchiveHolderID = "arbiter"

// ArchivePinPurpose is PIN_PURPOSE_ARCHIVE, the only pin purpose an archive
// put token may name.
const ArchivePinPurpose int32 = 3

// ArchiveClaims is the payload of an archive put token. Field order is the
// Arbiter's wire order.
type ArchiveClaims struct {
	Purpose       string `json:"purpose"`
	NetworkID     string `json:"network_id"`
	HolderID      string `json:"holder_id"`
	PinPurpose    int32  `json:"pin_purpose"`
	ScopeKey      string `json:"scope_key"`
	PayloadHash   string `json:"payload_hash"`
	PayloadLength uint64 `json:"payload_length"`
	// IssuedAt is unix seconds.
	IssuedAt int64 `json:"iat"`
}

// ArchiveScopeKey is the pin scope of the history archive through
// throughBlockSeq: "history:<network_id>:<through_block_seq>".
func ArchiveScopeKey(networkID string, throughBlockSeq uint64) string {
	return "history:" + networkID + ":" + strconv.FormatUint(throughBlockSeq, 10)
}

// archiveThrough returns the block sequence of scope if it is networkID's
// history scope with a positive canonical decimal (no sign, no leading
// zeros, at most 2^64-1).
func archiveThrough(networkID, scope string) (uint64, bool) {
	digits, ok := strings.CutPrefix(scope, "history:"+networkID+":")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != digits {
		return 0, false
	}
	return n, true
}

// SignArchive produces an archive put token for claims with key. It is the
// reference signer; the Arbiter's (arbiter-core authority
// SignDAArchivePutAt) is pinned to it by the shared vectors.
func SignArchive(key *secp256k1.PrivateKey, claims ArchiveClaims) (string, error) {
	if key == nil {
		return "", errors.New("writeauth: nil signing key")
	}
	return es256k.Sign(key, claims)
}

// ParseArchive decodes an archive put token, verifies its structure and
// recovers the signer. It checks nothing against a network, an authority
// list or a clock.
func ParseArchive(token string) (ArchiveClaims, string, error) {
	payloadJSON, signer, err := es256k.Recover(token, maxTokenBytes)
	if err != nil {
		return ArchiveClaims{}, "", fmt.Errorf("%w: %s", ErrMalformed, es256k.Detail(err))
	}
	var claims ArchiveClaims
	if err := es256k.StrictUnmarshal(payloadJSON, &claims); err != nil {
		return ArchiveClaims{}, "", fmt.Errorf("%w: payload: %v", ErrMalformed, err)
	}
	if claims.Purpose != ArchivePurpose {
		return ArchiveClaims{}, "", fmt.Errorf("%w: purpose %q", ErrMalformed, claims.Purpose)
	}
	if claims.PayloadHash == "" || claims.PayloadLength == 0 {
		return ArchiveClaims{}, "", fmt.Errorf("%w: payload_hash and payload_length are required", ErrMalformed)
	}
	return claims, signer, nil
}

// IsArchiveToken reports whether token's payload names ArchivePurpose. It
// only routes a token to VerifyArchive; it verifies nothing. Every other
// token, including one that does not decode, goes to Verify unchanged.
func IsArchiveToken(token string) bool {
	if len(token) == 0 || len(token) > maxTokenBytes {
		return false
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return false
	}
	payloadJSON, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	var peek struct {
		Purpose string `json:"purpose"`
	}
	if json.Unmarshal(payloadJSON, &peek) != nil {
		return false
	}
	return peek.Purpose == ArchivePurpose
}

// ArchiveAuthorities is the authority list an archive put token's signer
// must be on: the store's ReleasePins verifier (*releaseauth.Verifier), with
// a static list or the Arbiter's followed operational set.
type ArchiveAuthorities interface {
	// Authorized reports whether address is on the list; ready is false
	// while a followed list has not been loaded.
	Authorized(address string) (authorized, ready bool)
}

// Archive-only rejection reasons, used as metric label values next to the
// shared ones (malformed, not_allowed, stale, unavailable).
const (
	// ReasonWrongScope: a well-signed archive token for another network,
	// holder, pin purpose or scope.
	ReasonWrongScope = "wrong_scope"
	// ReasonNoAuthority: the store has no release authority list
	// (--enforcement=off), so no archive token can be verified.
	ReasonNoAuthority = "no_authority"
)

// ArchiveIdentity is an authenticated archive put: the Arbiter authority
// that signed it, the archive it is scoped to and the content it authorises.
type ArchiveIdentity struct {
	Signer          string
	ScopeKey        string
	ThroughBlockSeq uint64
	PayloadHash     string
	PayloadLength   uint64
}

// VerifyArchive authenticates an archive put token against this verifier's
// network and put skew and against authorities, which is nil when the store
// has no release authority list. It does not need the write allowlist to
// be loaded. Errors are *Error.
func (v *Verifier) VerifyArchive(token string, authorities ArchiveAuthorities) (ArchiveIdentity, error) {
	if token == "" {
		return ArchiveIdentity{}, &Error{Reason: ReasonMissing, Detail: "no " + MetadataKey + " metadata"}
	}
	claims, signer, err := ParseArchive(token)
	if err != nil {
		return ArchiveIdentity{}, &Error{Reason: ReasonMalformed, Detail: err.Error()}
	}
	network := v.allowlist.Load().NetworkID
	if claims.NetworkID != network {
		return ArchiveIdentity{}, &Error{Reason: ReasonWrongScope, Detail: fmt.Sprintf("archive token network_id %q is not this store's network", claims.NetworkID)}
	}
	if claims.HolderID != ArchiveHolderID {
		return ArchiveIdentity{}, &Error{Reason: ReasonWrongScope, Detail: fmt.Sprintf("archive token holder_id %q is not %q", claims.HolderID, ArchiveHolderID)}
	}
	if claims.PinPurpose != ArchivePinPurpose {
		return ArchiveIdentity{}, &Error{Reason: ReasonWrongScope, Detail: fmt.Sprintf("archive token pin_purpose %d is not PIN_PURPOSE_ARCHIVE (%d)", claims.PinPurpose, ArchivePinPurpose)}
	}
	through, ok := archiveThrough(network, claims.ScopeKey)
	if !ok {
		return ArchiveIdentity{}, &Error{Reason: ReasonWrongScope, Detail: fmt.Sprintf("archive token scope_key %q is not history:%s:<positive block seq>", claims.ScopeKey, network)}
	}
	if authorities == nil {
		return ArchiveIdentity{}, &Error{Reason: ReasonNoAuthority, Detail: "archive puts need a release authority list (--enforcement=dry_run|on)"}
	}
	authorized, ready := authorities.Authorized(signer)
	if !ready {
		return ArchiveIdentity{}, &Error{Reason: ReasonUnavailable, Detail: "the release authority list is not loaded yet (following the Arbiter's consensus history)"}
	}
	if !authorized {
		return ArchiveIdentity{}, &Error{Reason: ReasonNotAllowed, Detail: fmt.Sprintf("archive token signer %s is not a release authority", signer)}
	}
	skew := v.now().Sub(time.Unix(claims.IssuedAt, 0))
	if skew < -v.maxSkew || skew > v.maxSkew {
		return ArchiveIdentity{}, &Error{Reason: ReasonStale, Detail: fmt.Sprintf("iat is %s from the store clock (max %s)", skew.Round(time.Second), v.maxSkew)}
	}
	return ArchiveIdentity{
		Signer:          signer,
		ScopeKey:        claims.ScopeKey,
		ThroughBlockSeq: through,
		PayloadHash:     claims.PayloadHash,
		PayloadLength:   claims.PayloadLength,
	}, nil
}
