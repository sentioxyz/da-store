package core

import (
	"encoding/base64"
	"encoding/binary"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
)

// PinKey is the pin identity (holder_id, purpose, scope_key). Its storage
// encoding MUST be the length-prefixed byte string
//
//	len(holder) || holder || purpose || len(scope) || scope
//
// then base64url for the GCS object name — '/'-joining is not injective
// (design §2.3, review finding R2-H1) and would let releasing one key
// physically clobber another holder's legal hold.
type PinKey struct {
	HolderID string
	Purpose  pb.PinPurpose
	ScopeKey string
}

// Encode returns the unpadded base64url object-name-safe encoding described
// above. Lengths and purpose use fixed-width big-endian uint32 values so the
// byte profile is deterministic across architectures and implementations.
func (k PinKey) Encode() string {
	holder := []byte(k.HolderID)
	scope := []byte(k.ScopeKey)
	encoded := make([]byte, 0, 12+len(holder)+len(scope))
	encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(holder)))
	encoded = append(encoded, holder...)
	encoded = binary.BigEndian.AppendUint32(encoded, uint32(k.Purpose))
	encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(scope)))
	encoded = append(encoded, scope...)
	return base64.RawURLEncoding.EncodeToString(encoded)
}

// PinRecord is the JSON body of a control-bucket pin object
// (design §2.3). State transitions (review finding R2-M5, fixed form):
//
//	absent            --Pin-->     {Epoch:1, active} with members
//	{e, active}       --Pin-->     union into epoch e (idempotent)
//	{e, active}       --Release--> {e, released}      (O(1), whole key)
//	{e, released}     --Pin-->     {e+1, active} with new members (atomic CAS)
//
// A ref only counts as held iff the record is active — and only refs listed
// under the CURRENT epoch count. Union writes may include only refs whose
// payload object existence was verified in this request (successful_refs,
// review finding R5-M4); NOT_FOUND refs are reported and never recorded.
//
// The release watermark (ReleaseSeq, ReleaseTokenSHA256) is the per-key
// anti-replay state of da.proto ReleasePinsRequest.authority_jws: the
// highest release_seq accepted for this key and the hash of the token that
// carried it. Every transition above carries it forward unchanged, including
// re-activation into a new epoch, so an old release token stays refused
// after the key is re-pinned. An authorised release of an absent key writes
// {Epoch:0, released} with the watermark (a tombstone), which a later Pin
// turns into {Epoch:1, active}.
type PinRecord struct {
	Holder    string   `json:"holder"`
	Purpose   int32    `json:"purpose"`
	Scope     string   `json:"scope"`
	Epoch     uint64   `json:"epoch"`
	State     string   `json:"state"` // "active" | "released"
	Refs      []string `json:"refs"`
	UpdatedMS int64    `json:"updated_ms"`

	ReleaseSeq         uint64 `json:"release_seq,omitempty"`
	ReleaseTokenSHA256 string `json:"release_token_sha256,omitempty"`
}
