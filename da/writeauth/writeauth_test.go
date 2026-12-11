package writeauth

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
)

// Test vector shared with the writer-side implementations in other
// repositories: the well-known public test key below with vectorClaims must
// sign to exactly vectorToken. Signing is RFC 6979 deterministic, so any
// conforming ES256K signer (go-ethereum's crypto.Sign with v+27 included)
// reproduces it byte for byte.
const (
	vectorKeyHex  = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"
	vectorAddress = "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23"
	vectorToken   = "eyJhbGciOiJFUzI1NksiLCJ0eXAiOiJKV1QifQ.eyJwdXJwb3NlIjoiZGEtcHV0LXYxIiwibmV0d29ya19pZCI6ImRldm5ldC10ZXN0IiwiaW5kZXhlcl9pZCI6Nywic25vZGVfbm9kZV9pZCI6InNub2RlLWEiLCJwYXlsb2FkX2hhc2giOiIweGJhNzgxNmJmOGYwMWNmZWE0MTQxNDBkZTVkYWUyMjIzYjAwMzYxYTM5NjE3N2E5Y2I0MTBmZjYxZjIwMDE1YWQiLCJwYXlsb2FkX2xlbmd0aCI6MywiaWF0IjoxNzYwMDAwMDAwfQ.XTsU6it4AM3HTvoMilWOb3jYL2dLzveuDhK2FV6lSGkXR9eaclLJ2KNy5pvWM9NKrnl1oND5mHVG1dW5beLL3Bs"
)

var vectorClaims = Claims{
	Purpose:       Purpose,
	NetworkID:     "devnet-test",
	IndexerID:     7,
	SNodeNodeID:   "snode-a",
	PayloadHash:   "0xba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", // sha256("abc")
	PayloadLength: 3,
	IssuedAt:      1760000000,
}

func vectorKey(t *testing.T) *secp256k1.PrivateKey {
	t.Helper()
	raw, err := hex.DecodeString(vectorKeyHex)
	if err != nil {
		t.Fatal(err)
	}
	return secp256k1.PrivKeyFromBytes(raw)
}

func TestSignMatchesVector(t *testing.T) {
	key := vectorKey(t)
	if got := Address(key.PubKey()); got != vectorAddress {
		t.Fatalf("address = %s, want %s", got, vectorAddress)
	}
	token, err := Sign(key, vectorClaims)
	if err != nil {
		t.Fatal(err)
	}
	if token != vectorToken {
		t.Fatalf("token = %s\nwant    %s", token, vectorToken)
	}
	claims, signer, err := Parse(token)
	if err != nil {
		t.Fatal(err)
	}
	if signer != vectorAddress || claims != vectorClaims {
		t.Fatalf("Parse = %+v %s", claims, signer)
	}
}

func TestParseRefusesTamperedAndMalformedTokens(t *testing.T) {
	token, err := Sign(vectorKey(t), vectorClaims)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(token, ".")
	other := vectorClaims
	other.IndexerID = 8
	otherToken, err := Sign(vectorKey(t), other)
	if err != nil {
		t.Fatal(err)
	}
	// Swapping in another payload under the original signature recovers a
	// different key (or none): never the enrolled signer.
	swapped := parts[0] + "." + strings.Split(otherToken, ".")[1] + "." + parts[2]
	if _, signer, err := Parse(swapped); err == nil && signer == vectorAddress {
		t.Fatal("payload swap kept the signer")
	}
	for name, bad := range map[string]string{
		"empty":       "",
		"two parts":   parts[0] + "." + parts[1],
		"bad sig b64": parts[0] + "." + parts[1] + ".!!",
		"short sig":   parts[0] + "." + parts[1] + ".AAAA",
		"alg none":    "eyJhbGciOiJub25lIn0." + parts[1] + "." + parts[2],
		"huge":        strings.Repeat("a", maxTokenBytes+1),
	} {
		if _, _, err := Parse(bad); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: err = %v, want ErrMalformed", name, err)
		}
	}
	wrongPurpose := vectorClaims
	wrongPurpose.Purpose = "arbiter-snode-enrollment-v1"
	token, err = Sign(vectorKey(t), wrongPurpose)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := Parse(token); !errors.Is(err, ErrMalformed) {
		t.Fatalf("wrong purpose: err = %v", err)
	}
}

func testAllowlist(t *testing.T) *Allowlist {
	t.Helper()
	list, err := ParseAllowlist([]byte(`{"network_id":"devnet-test","writers":[
		{"indexer_id":7,"signer":"` + vectorAddress + `","snode_node_id":"snode-a"},
		{"indexer_id":0,"signer":"0x00000000000000000000000000000000000000aa","snode_node_id":"snode-b"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return list
}

func TestVerify(t *testing.T) {
	verifier, err := NewVerifier(testAllowlist(t), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	verifier.now = func() time.Time { return time.Unix(vectorClaims.IssuedAt+30, 0) }
	key := vectorKey(t)
	sign := func(mutate func(*Claims)) string {
		claims := vectorClaims
		mutate(&claims)
		token, err := Sign(key, claims)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	identity, err := verifier.Verify(sign(func(*Claims) {}))
	if err != nil {
		t.Fatal(err)
	}
	if identity.Writer.IndexerID != 7 || identity.PayloadHash != vectorClaims.PayloadHash || identity.PayloadLength != 3 {
		t.Fatalf("identity = %+v", identity)
	}
	for name, test := range map[string]struct {
		token  string
		reason string
	}{
		"missing":       {"", ReasonMissing},
		"garbage":       {"x.y.z", ReasonMalformed},
		"other network": {sign(func(c *Claims) { c.NetworkID = "mainnet" }), ReasonNotAllowed},
		"unknown":       {sign(func(c *Claims) { c.IndexerID = 99 }), ReasonNotAllowed},
		"wrong signer":  {sign(func(c *Claims) { c.IndexerID = 0; c.SNodeNodeID = "snode-b" }), ReasonNotAllowed},
		"wrong node":    {sign(func(c *Claims) { c.SNodeNodeID = "snode-b" }), ReasonNotAllowed},
		"old":           {sign(func(c *Claims) { c.IssuedAt -= 120 }), ReasonStale},
		"future":        {sign(func(c *Claims) { c.IssuedAt += 120 }), ReasonStale},
	} {
		_, err := verifier.Verify(test.token)
		var authErr *Error
		if !errors.As(err, &authErr) || authErr.Reason != test.reason {
			t.Errorf("%s: err = %v, want reason %s", name, err, test.reason)
		}
	}
}

func TestParseAllowlistValidation(t *testing.T) {
	for name, raw := range map[string]string{
		"no network":    `{"writers":[]}`,
		"upper signer":  `{"network_id":"n","writers":[{"indexer_id":1,"signer":"0x00000000000000000000000000000000000000AA","snode_node_id":"a"}]}`,
		"no node":       `{"network_id":"n","writers":[{"indexer_id":1,"signer":"0x00000000000000000000000000000000000000aa"}]}`,
		"dup indexer":   `{"network_id":"n","writers":[{"indexer_id":1,"signer":"0x00000000000000000000000000000000000000aa","snode_node_id":"a"},{"indexer_id":1,"signer":"0x00000000000000000000000000000000000000bb","snode_node_id":"b"}]}`,
		"dup signer":    `{"network_id":"n","writers":[{"indexer_id":1,"signer":"0x00000000000000000000000000000000000000aa","snode_node_id":"a"},{"indexer_id":2,"signer":"0x00000000000000000000000000000000000000aa","snode_node_id":"b"}]}`,
		"dup node":      `{"network_id":"n","writers":[{"indexer_id":1,"signer":"0x00000000000000000000000000000000000000aa","snode_node_id":"a"},{"indexer_id":2,"signer":"0x00000000000000000000000000000000000000bb","snode_node_id":"a"}]}`,
		"unknown field": `{"network_id":"n","writers":[],"extra":1}`,
	} {
		if _, err := ParseAllowlist([]byte(raw)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestWatchFileReloadsAndKeepsLastGood(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "allowlist.json")
	initial := []byte(`{"network_id":"n","writers":[]}`)
	if err := os.WriteFile(path, initial, 0o600); err != nil {
		t.Fatal(err)
	}
	list, data, err := LoadAllowlistFile(path)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := NewVerifier(list, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reloaded := make(chan *Allowlist, 4)
	failed := make(chan error, 16)
	go verifier.WatchFile(ctx, path, data, 5*time.Millisecond,
		func(list *Allowlist) { reloaded <- list },
		func(err error) {
			select {
			case failed <- err:
			default:
			}
		})

	if err := os.WriteFile(path, []byte(`not json`), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-failed:
	case <-time.After(5 * time.Second):
		t.Fatal("bad file not reported")
	}
	if len(verifier.Allowlist().Writers) != 0 {
		t.Fatal("bad file replaced the allowlist")
	}
	if err := os.WriteFile(path, []byte(`{"network_id":"other","writers":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if verifier.Allowlist().NetworkID != "n" {
		t.Fatal("network change accepted")
	}
	if err := os.WriteFile(path, []byte(`{"network_id":"n","writers":[{"indexer_id":1,"signer":"0x00000000000000000000000000000000000000aa","snode_node_id":"a"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case list := <-reloaded:
		if len(list.Writers) != 1 || len(verifier.Allowlist().Writers) != 1 {
			t.Fatalf("reloaded = %+v", list)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("good file not reloaded")
	}
}

func TestNewAllowlistValidatesLikeTheFile(t *testing.T) {
	list, err := NewAllowlist("n", []Writer{{IndexerID: 0, Signer: vectorAddress, SNodeNodeID: "snode-a"}})
	if err != nil {
		t.Fatal(err)
	}
	if list.NetworkID != "n" || len(list.Writers) != 1 || list.byIndexer[0].SNodeNodeID != "snode-a" {
		t.Fatalf("list = %+v", list)
	}
	for name, test := range map[string]struct {
		network string
		writers []Writer
	}{
		"no network":   {"", nil},
		"upper signer": {"n", []Writer{{IndexerID: 1, Signer: "0x00000000000000000000000000000000000000AA", SNodeNodeID: "a"}}},
		"dup indexer": {"n", []Writer{
			{IndexerID: 1, Signer: "0x00000000000000000000000000000000000000aa", SNodeNodeID: "a"},
			{IndexerID: 1, Signer: "0x00000000000000000000000000000000000000bb", SNodeNodeID: "b"}}},
	} {
		if _, err := NewAllowlist(test.network, test.writers); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestPendingVerifierRefusesUntilAnAllowlistArrives(t *testing.T) {
	verifier, err := NewPendingVerifier("devnet-test", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	verifier.now = func() time.Time { return time.Unix(vectorClaims.IssuedAt, 0) }
	if verifier.Ready() {
		t.Fatal("pending verifier reports ready")
	}
	token, err := Sign(vectorKey(t), vectorClaims)
	if err != nil {
		t.Fatal(err)
	}
	var authErr *Error
	if _, err := verifier.Verify(token); !errors.As(err, &authErr) || authErr.Reason != ReasonUnavailable {
		t.Fatalf("pending verify: %v, want reason %s", err, ReasonUnavailable)
	}
	// A missing or malformed token is still reported as such.
	if _, err := verifier.Verify(""); !errors.As(err, &authErr) || authErr.Reason != ReasonMissing {
		t.Fatalf("pending verify without token: %v", err)
	}
	other, err := NewAllowlist("mainnet", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifier.SetAllowlist(other); err == nil {
		t.Fatal("pending verifier accepted another network")
	}
	if err := verifier.SetAllowlist(testAllowlist(t)); err != nil {
		t.Fatal(err)
	}
	if !verifier.Ready() {
		t.Fatal("verifier not ready after SetAllowlist")
	}
	if _, err := verifier.Verify(token); err != nil {
		t.Fatalf("verify after allowlist: %v", err)
	}
	if _, err := NewPendingVerifier(" ", time.Minute); err == nil {
		t.Fatal("pending verifier without network accepted")
	}
}

func TestEqualWriters(t *testing.T) {
	a := testAllowlist(t)
	b := testAllowlist(t)
	if !a.SameWriters(b) {
		t.Fatal("identical lists differ")
	}
	c, err := NewAllowlist(a.NetworkID, a.Writers[:1])
	if err != nil {
		t.Fatal(err)
	}
	if a.SameWriters(c) || a.SameWriters(nil) {
		t.Fatal("different lists compare equal")
	}
}

func TestQuarantineSet(t *testing.T) {
	q := NewQuarantine()
	if q.Contains(0) || len(q.IDs()) != 0 {
		t.Fatal("a new quarantine is not empty")
	}
	if !q.Set([]uint64{5, 2, 5}) {
		t.Fatal("first set reported unchanged")
	}
	if !q.Contains(2) || !q.Contains(5) || q.Contains(3) {
		t.Fatalf("ids = %v", q.IDs())
	}
	if ids := q.IDs(); len(ids) != 2 || ids[0] != 2 || ids[1] != 5 {
		t.Fatalf("ids = %v, want [2 5]", ids)
	}
	if q.Set([]uint64{5, 2}) {
		t.Fatal("the same set reported changed")
	}
	if !q.Set(nil) || q.Contains(2) {
		t.Fatal("clearing failed")
	}
}
