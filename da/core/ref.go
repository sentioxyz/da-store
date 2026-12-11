// Package core implements the contract semantics of the Sentio payload
// store: ref minting, dedupe, pin lifecycle. All da.proto MUSTs live here;
// backends stay dumb.
package core

import (
	"encoding/hex"
	"strconv"
	"strings"
)

// ContentID is the contract's content identity: the (payload_hash,
// payload_length) pair that keys dedupe, ref minting, and put idempotency.
type ContentID struct {
	Hash   [32]byte // SHA-256 of the payload bytes
	Length uint64   // exact payload byte length; never zero for a valid put
}

// Ref format (design §2.1): "da1:sha256:<64-hex-lowercase>:<decimal-length>".
// Deterministic function of ContentID — concurrent-put convergence, idempotent
// re-put, and ref stability hold with zero coordination. Callers never parse
// refs; the server parses only refs it minted itself.
//
// MintRef and ParseRef are implemented in core (not blob): the ref scheme is
// contract surface, not storage detail.
func MintRef(id ContentID) string {
	return "da1:sha256:" + hex.EncodeToString(id.Hash[:]) + ":" + strconv.FormatUint(id.Length, 10)
}

// ParseRef returns the ContentID for a ref this server could have minted.
// A syntactically invalid ref is reported via ok=false and is treated as
// never-stored (NOT_FOUND) by fetch/stat/pin — never a gRPC error.
func ParseRef(ref string) (id ContentID, ok bool) {
	const prefix = "da1:sha256:"
	if !strings.HasPrefix(ref, prefix) {
		return ContentID{}, false
	}

	remainder := ref[len(prefix):]
	hashText, lengthText, found := strings.Cut(remainder, ":")
	if !found || len(hashText) != hex.EncodedLen(len(id.Hash)) || lengthText == "" {
		return ContentID{}, false
	}
	for _, char := range hashText {
		if !((char >= '0' && char <= '9') || (char >= 'a' && char <= 'f')) {
			return ContentID{}, false
		}
	}
	if _, err := hex.Decode(id.Hash[:], []byte(hashText)); err != nil {
		return ContentID{}, false
	}

	length, err := strconv.ParseUint(lengthText, 10, 64)
	if err != nil || length == 0 || strconv.FormatUint(length, 10) != lengthText {
		return ContentID{}, false
	}
	id.Length = length
	return id, true
}
