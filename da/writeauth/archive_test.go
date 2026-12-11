package writeauth

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/sentioxyz/da-store/da/internal/es256k"
	"github.com/sentioxyz/da-store/da/releaseauth"
)

// TestArbiterArchivePutVectors verifies the Arbiter's own archive put tokens
// (a copy of arbiter-core authority/testdata/da_archive_put_vectors.json):
// the reference signer reproduces each token byte for byte, its payload is
// the vector's payload_json, and VerifyArchive accepts it against the
// vector address as a static and as a follow-installed authority list.
func TestArbiterArchivePutVectors(t *testing.T) {
	raw, err := os.ReadFile("testdata/arbiter_archive_put_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		PrivateKeyHex string `json:"private_key_hex"`
		Address       string `json:"address"`
		Vectors       []struct {
			Name    string        `json:"name"`
			Claims  ArchiveClaims `json:"claims"`
			Payload string        `json:"payload_json"`
			Token   string        `json:"token"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Vectors) == 0 {
		t.Fatal("no vectors")
	}
	if file.PrivateKeyHex != vectorKeyHex || file.Address != vectorAddress {
		t.Fatalf("vector key = %s %s", file.PrivateKeyHex, file.Address)
	}
	static, err := releaseauth.NewVerifier([]string{file.Address}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	followed := releaseauth.NewPendingVerifier(time.Minute)
	if err := followed.SetAuthorities([]string{"0x00000000000000000000000000000000000000aa", file.Address}); err != nil {
		t.Fatal(err)
	}
	for _, v := range file.Vectors {
		token, err := SignArchive(vectorKey(t), v.Claims)
		if err != nil {
			t.Fatal(err)
		}
		if token != v.Token {
			t.Fatalf("%s: token = %s\nwant    %s", v.Name, token, v.Token)
		}
		payload, err := base64.RawURLEncoding.DecodeString(strings.Split(v.Token, ".")[1])
		if err != nil || string(payload) != v.Payload {
			t.Fatalf("%s: payload %q, %v; want %q", v.Name, payload, err, v.Payload)
		}
		if !IsArchiveToken(v.Token) {
			t.Fatalf("%s: not routed as an archive token", v.Name)
		}
		claims, signer, err := ParseArchive(v.Token)
		if err != nil || signer != file.Address || claims != v.Claims {
			t.Fatalf("%s: ParseArchive = %+v %s %v", v.Name, claims, signer, err)
		}
		verifier, err := NewPendingVerifier(v.Claims.NetworkID, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		verifier.now = func() time.Time { return time.Unix(v.Claims.IssuedAt, 0) }
		for name, authorities := range map[string]ArchiveAuthorities{"static": static, "followed": followed} {
			identity, err := verifier.VerifyArchive(v.Token, authorities)
			if err != nil {
				t.Fatalf("%s/%s: %v", v.Name, name, err)
			}
			if identity.Signer != file.Address || identity.ScopeKey != v.Claims.ScopeKey ||
				identity.PayloadHash != v.Claims.PayloadHash || identity.PayloadLength != v.Claims.PayloadLength {
				t.Fatalf("%s/%s: identity = %+v", v.Name, name, identity)
			}
		}
	}
}

var archiveClaims = ArchiveClaims{
	Purpose:       ArchivePurpose,
	NetworkID:     "devnet-test",
	HolderID:      ArchiveHolderID,
	PinPurpose:    ArchivePinPurpose,
	ScopeKey:      "history:devnet-test:256",
	PayloadHash:   "0xba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
	PayloadLength: 3,
	IssuedAt:      1760000000,
}

func signArchive(t *testing.T, key *secp256k1.PrivateKey, mutate func(*ArchiveClaims)) string {
	t.Helper()
	claims := archiveClaims
	mutate(&claims)
	token, err := SignArchive(key, claims)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func reasonOf(err error) string {
	var authErr *Error
	if errors.As(err, &authErr) {
		return authErr.Reason
	}
	return ""
}

func TestVerifyArchiveRefusals(t *testing.T) {
	verifier, err := NewVerifier(testAllowlist(t), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	verifier.now = func() time.Time { return time.Unix(archiveClaims.IssuedAt+30, 0) }
	key := vectorKey(t)
	other := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{5}, 32))
	authorities, err := releaseauth.NewVerifier([]string{vectorAddress}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	identity, err := verifier.VerifyArchive(signArchive(t, key, func(*ArchiveClaims) {}), authorities)
	if err != nil {
		t.Fatal(err)
	}
	if identity.Signer != vectorAddress || identity.ThroughBlockSeq != 256 || identity.PayloadHash != archiveClaims.PayloadHash || identity.PayloadLength != 3 {
		t.Fatalf("identity = %+v", identity)
	}
	// A da-put-v1 payload under the archive parser, and unknown fields, are
	// malformed: the payload is parsed strictly.
	putToken, err := Sign(key, vectorClaims)
	if err != nil {
		t.Fatal(err)
	}
	extra, err := es256k.Sign(key, map[string]any{
		"purpose": ArchivePurpose, "network_id": "devnet-test", "holder_id": "arbiter", "pin_purpose": 3,
		"scope_key": "history:devnet-test:1", "payload_hash": "0x01", "payload_length": 1, "iat": archiveClaims.IssuedAt, "extra": 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		token  string
		reason string
	}{
		"missing":             {"", ReasonMissing},
		"garbage":             {"x.y.z", ReasonMalformed},
		"put token":           {putToken, ReasonMalformed},
		"unknown field":       {extra, ReasonMalformed},
		"no payload hash":     {signArchive(t, key, func(c *ArchiveClaims) { c.PayloadHash = "" }), ReasonMalformed},
		"no payload length":   {signArchive(t, key, func(c *ArchiveClaims) { c.PayloadLength = 0 }), ReasonMalformed},
		"other network":       {signArchive(t, key, func(c *ArchiveClaims) { c.NetworkID, c.ScopeKey = "mainnet", "history:mainnet:256" }), ReasonWrongScope},
		"holder":              {signArchive(t, key, func(c *ArchiveClaims) { c.HolderID = "indexer" }), ReasonWrongScope},
		"pin purpose replay":  {signArchive(t, key, func(c *ArchiveClaims) { c.PinPurpose = 1 }), ReasonWrongScope},
		"scope other network": {signArchive(t, key, func(c *ArchiveClaims) { c.ScopeKey = "history:mainnet:256" }), ReasonWrongScope},
		"scope zero":          {signArchive(t, key, func(c *ArchiveClaims) { c.ScopeKey = "history:devnet-test:0" }), ReasonWrongScope},
		"scope leading zero":  {signArchive(t, key, func(c *ArchiveClaims) { c.ScopeKey = "history:devnet-test:0256" }), ReasonWrongScope},
		"scope sign":          {signArchive(t, key, func(c *ArchiveClaims) { c.ScopeKey = "history:devnet-test:+256" }), ReasonWrongScope},
		"scope empty seq":     {signArchive(t, key, func(c *ArchiveClaims) { c.ScopeKey = "history:devnet-test:" }), ReasonWrongScope},
		"scope over uint64":   {signArchive(t, key, func(c *ArchiveClaims) { c.ScopeKey = "history:devnet-test:18446744073709551616" }), ReasonWrongScope},
		"scope other prefix":  {signArchive(t, key, func(c *ArchiveClaims) { c.ScopeKey = "audit:devnet-test:256" }), ReasonWrongScope},
		"scope trailing":      {signArchive(t, key, func(c *ArchiveClaims) { c.ScopeKey = "history:devnet-test:256:1" }), ReasonWrongScope},
		"wrong signer":        {signArchive(t, other, func(*ArchiveClaims) {}), ReasonNotAllowed},
		"old":                 {signArchive(t, key, func(c *ArchiveClaims) { c.IssuedAt -= 120 }), ReasonStale},
		"future":              {signArchive(t, key, func(c *ArchiveClaims) { c.IssuedAt += 120 }), ReasonStale},
	} {
		if _, err := verifier.VerifyArchive(test.token, authorities); reasonOf(err) != test.reason {
			t.Errorf("%s: err = %v, want reason %s", name, err, test.reason)
		}
	}
	// Without a release authority list nothing verifies, with a clear reason.
	_, err = verifier.VerifyArchive(signArchive(t, key, func(*ArchiveClaims) {}), nil)
	if reasonOf(err) != ReasonNoAuthority || !strings.Contains(err.Error(), "--enforcement=dry_run|on") {
		t.Fatalf("no authority list: %v", err)
	}
}

// TestVerifyArchiveFollowsTheInstalledList: a pending (followed) list makes
// every well-scoped token unavailable; an installed list admits its
// authorities and a replacement revokes the old ones. The write allowlist
// need not be loaded.
func TestVerifyArchiveFollowsTheInstalledList(t *testing.T) {
	verifier, err := NewPendingVerifier("devnet-test", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	verifier.now = func() time.Time { return time.Unix(archiveClaims.IssuedAt, 0) }
	key := vectorKey(t)
	token := signArchive(t, key, func(*ArchiveClaims) {})
	authorities := releaseauth.NewPendingVerifier(time.Minute)
	if _, err := verifier.VerifyArchive(token, authorities); reasonOf(err) != ReasonUnavailable {
		t.Fatalf("pending list: %v", err)
	}
	// Scope is checked before the list: a wrong-scope token is not unavailable.
	if _, err := verifier.VerifyArchive(signArchive(t, key, func(c *ArchiveClaims) { c.HolderID = "x" }), authorities); reasonOf(err) != ReasonWrongScope {
		t.Fatalf("pending list, wrong scope: %v", err)
	}
	if err := authorities.SetAuthorities([]string{vectorAddress}); err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.VerifyArchive(token, authorities); err != nil {
		t.Fatalf("installed list: %v", err)
	}
	if err := authorities.SetAuthorities([]string{"0x00000000000000000000000000000000000000aa"}); err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.VerifyArchive(token, authorities); reasonOf(err) != ReasonNotAllowed {
		t.Fatalf("revoked: %v", err)
	}
}

func TestIsArchiveTokenOnlyRoutes(t *testing.T) {
	putToken, err := Sign(vectorKey(t), vectorClaims)
	if err != nil {
		t.Fatal(err)
	}
	archive := signArchive(t, vectorKey(t), func(*ArchiveClaims) {})
	parts := strings.Split(archive, ".")
	for name, test := range map[string]struct {
		token string
		want  bool
	}{
		"archive":           {archive, true},
		"bad signature":     {parts[0] + "." + parts[1] + ".AAAA", true}, // routed, then refused as malformed
		"put token":         {putToken, false},
		"empty":             {"", false},
		"garbage":           {"x.y.z", false},
		"multiple":          {"\x00multiple", false},
		"huge":              {parts[0] + "." + parts[1] + "." + strings.Repeat("A", maxTokenBytes), false},
		"payload not json":  {parts[0] + "." + base64.RawURLEncoding.EncodeToString([]byte("nope")) + "." + parts[2], false},
		"purpose elsewhere": {parts[0] + "." + base64.RawURLEncoding.EncodeToString([]byte(`{"purpose":"da-put-v1","x":"da-archive-put-v1"}`)) + "." + parts[2], false},
	} {
		if got := IsArchiveToken(test.token); got != test.want {
			t.Errorf("%s: IsArchiveToken = %v, want %v", name, got, test.want)
		}
	}
	// The put verifier is unchanged by the second kind: an archive token is
	// malformed to Verify, as any other purpose is.
	verifier, err := NewVerifier(testAllowlist(t), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.Verify(archive); reasonOf(err) != ReasonMalformed {
		t.Fatalf("Verify(archive token) = %v, want malformed", err)
	}
}

func TestArchiveScopeKey(t *testing.T) {
	if got := ArchiveScopeKey("devnet2-si-v2", 256); got != "history:devnet2-si-v2:256" {
		t.Fatalf("ArchiveScopeKey = %s", got)
	}
}
