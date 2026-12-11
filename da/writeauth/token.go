// Package writeauth authenticates payload puts to an enrolled indexer.
//
// A writer attaches one put token per put RPC in the gRPC metadata key
// MetadataKey. The token is an ES256K compact JWS (keccak256 over the JWS
// signing input, a 65-byte r||s||v signature with v = 27 + recovery id) by the
// indexer's enrolled secp256k1 signer — the key whose address the Arbiter
// lists as si_indexers[i].signer and with which the indexer's SNode signs its
// other messages. Its payload binds the network, the indexer entry and the
// put's content address, so a captured token authorises only a re-put of the
// same bytes, which the store dedupes:
//
//	{"purpose":"da-put-v1","network_id":"…","indexer_id":0,
//	 "snode_node_id":"…","payload_hash":"0x…","payload_length":123,
//	 "iat":1731234567}
//
// The store recovers the signer from the signature and checks it against an
// allowlist of (indexer_id, signer, snode_node_id) entries, the same identity
// a transport certificate names once mTLS lands
// (spiffe://sentio-network/<network_id>/snode/<snode_node_id>).
//
// A second kind in the same metadata key, da-archive-put-v1 (archive.go),
// authorises the Arbiter's history-archive puts; it is signed by an Arbiter
// authority key and checked against the ReleasePins authority list instead
// of the allowlist (VerifyArchive). Verify handles only da-put-v1.
package writeauth

import (
	"errors"
	"fmt"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/sentioxyz/da-store/da/internal/es256k"
)

// MetadataKey is the gRPC metadata key that carries the put token.
const MetadataKey = "sentio-da-put-auth"

// Purpose is the domain-separation tag of a put token.
const Purpose = "da-put-v1"

// Claims is the payload of a put token.
type Claims struct {
	Purpose       string `json:"purpose"`
	NetworkID     string `json:"network_id"`
	IndexerID     uint64 `json:"indexer_id"`
	SNodeNodeID   string `json:"snode_node_id"`
	PayloadHash   string `json:"payload_hash"`
	PayloadLength uint64 `json:"payload_length"`
	// IssuedAt is unix seconds.
	IssuedAt int64 `json:"iat"`
}

// ErrMalformed marks a token that does not parse or whose signature does not
// recover a key.
var ErrMalformed = errors.New("malformed put token")

const maxTokenBytes = 4 << 10

// Sign produces a put token for claims with key. It is the reference
// implementation of the writer side; clients in other repositories must stay
// byte-compatible with it (see the test vector in token_test.go).
func Sign(key *secp256k1.PrivateKey, claims Claims) (string, error) {
	if key == nil {
		return "", errors.New("writeauth: nil signing key")
	}
	return es256k.Sign(key, claims)
}

// Parse decodes token, verifies its structure and recovers the signer. It
// returns the claims and the signer as a lowercase 0x-prefixed address. It
// checks nothing against an allowlist or a clock.
func Parse(token string) (Claims, string, error) {
	payloadJSON, signer, err := es256k.Recover(token, maxTokenBytes)
	if err != nil {
		return Claims{}, "", fmt.Errorf("%w: %s", ErrMalformed, es256k.Detail(err))
	}
	var claims Claims
	if err := es256k.StrictUnmarshal(payloadJSON, &claims); err != nil {
		return Claims{}, "", fmt.Errorf("%w: payload: %v", ErrMalformed, err)
	}
	if claims.Purpose != Purpose {
		return Claims{}, "", fmt.Errorf("%w: purpose %q", ErrMalformed, claims.Purpose)
	}
	return claims, signer, nil
}

// Address is the lowercase 0x-prefixed Ethereum address of pub.
func Address(pub *secp256k1.PublicKey) string { return es256k.Address(pub) }
