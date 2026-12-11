// Package es256k implements the ES256K compact JWS shared by the Arbiter's
// authority and SNode tokens and housegate pkg/auth: keccak256 over
// base64url(header) + "." + base64url(payload), a 65-byte r||s||v signature
// with v = 27 + recovery id, and authorisation by recovering the signer's
// Ethereum address.
package es256k

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
	"golang.org/x/crypto/sha3"
)

// ErrMalformed marks a token that does not parse or whose signature does
// not recover a key.
var ErrMalformed = errors.New("malformed token")

type header struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

// Sign returns the compact JWS of payload (JSON-encoded) signed by key.
func Sign(key *secp256k1.PrivateKey, payload any) (string, error) {
	if key == nil {
		return "", errors.New("es256k: nil signing key")
	}
	headerJSON, err := json.Marshal(header{Alg: "ES256K", Typ: "JWT"})
	if err != nil {
		return "", err
	}
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	input := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(payloadJSON)
	compact := ecdsa.SignCompact(key, Keccak256([]byte(input)), false)
	// compact is [27+recid] || r || s; the token carries r || s || (27+recid).
	signature := make([]byte, 65)
	copy(signature, compact[1:])
	signature[64] = compact[0]
	return input + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

// Recover checks the structure of a token of at most maxBytes, recovers the
// signer and returns the decoded payload JSON and the signer as a lowercase
// 0x-prefixed address. Errors wrap ErrMalformed.
func Recover(token string, maxBytes int) ([]byte, string, error) {
	if len(token) == 0 || len(token) > maxBytes {
		return nil, "", fmt.Errorf("%w: bad length", ErrMalformed)
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, "", fmt.Errorf("%w: want three JWS segments", ErrMalformed)
	}
	headerJSON, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, "", fmt.Errorf("%w: header encoding", ErrMalformed)
	}
	var h header
	if err := StrictUnmarshal(headerJSON, &h); err != nil || h.Alg != "ES256K" {
		return nil, "", fmt.Errorf("%w: header must be ES256K", ErrMalformed)
	}
	payloadJSON, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, "", fmt.Errorf("%w: payload encoding", ErrMalformed)
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(signature) != 65 {
		return nil, "", fmt.Errorf("%w: signature must be 65 bytes", ErrMalformed)
	}
	v := signature[64]
	if v < 27 || v > 30 {
		return nil, "", fmt.Errorf("%w: signature recovery byte", ErrMalformed)
	}
	compact := make([]byte, 65)
	compact[0] = v // uncompressed-key form: 27 + recid
	copy(compact[1:], signature[:64])
	pub, _, err := ecdsa.RecoverCompact(compact, Keccak256([]byte(parts[0]+"."+parts[1])))
	if err != nil {
		return nil, "", fmt.Errorf("%w: signature does not recover: %v", ErrMalformed, err)
	}
	return payloadJSON, Address(pub), nil
}

// Detail is the message of a Recover error without its ErrMalformed
// prefix, for callers that wrap it in their own sentinel.
func Detail(err error) string {
	return strings.TrimPrefix(err.Error(), ErrMalformed.Error()+": ")
}

// Address is the lowercase 0x-prefixed Ethereum address of pub.
func Address(pub *secp256k1.PublicKey) string {
	uncompressed := pub.SerializeUncompressed()
	return "0x" + hex.EncodeToString(Keccak256(uncompressed[1:])[12:])
}

// Keccak256 is the legacy (Ethereum) Keccak-256 of data.
func Keccak256(data []byte) []byte {
	hash := sha3.NewLegacyKeccak256()
	hash.Write(data)
	return hash.Sum(nil)
}

// StrictUnmarshal decodes one JSON value into target, refusing unknown
// fields and trailing data.
func StrictUnmarshal(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if decoder.More() {
		return errors.New("trailing data")
	}
	return nil
}
