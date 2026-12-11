package core_test

import (
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/sentioxyz/da-store/da/core"
)

func TestRefRoundTrip(t *testing.T) {
	payload := []byte("stage-two-ref")
	id := core.ContentID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}

	ref := core.MintRef(id)
	want := "da1:sha256:420266211f4a34484e0cc3cfcea032e537562d2da4202f84a5927a19b6082b5f:13"
	if ref != want {
		t.Fatalf("MintRef() = %q, want %q", ref, want)
	}

	got, ok := core.ParseRef(ref)
	if !ok {
		t.Fatal("ParseRef() rejected a minted ref")
	}
	if got != id {
		t.Fatalf("ParseRef() = %+v, want %+v", got, id)
	}
}

func TestParseRefRejectsNonCanonicalRefs(t *testing.T) {
	hash := strings.Repeat("a", 64)
	tests := map[string]string{
		"wrong scheme":        "da2:sha256:" + hash + ":1",
		"wrong algorithm":     "da1:sha512:" + hash + ":1",
		"short hash":          "da1:sha256:" + hash[:63] + ":1",
		"uppercase hash":      "da1:sha256:" + strings.ToUpper(hash) + ":1",
		"non-hex hash":        "da1:sha256:" + hash[:63] + "g:1",
		"zero length":         "da1:sha256:" + hash + ":0",
		"leading-zero length": "da1:sha256:" + hash + ":01",
		"negative length":     "da1:sha256:" + hash + ":-1",
		"overflowing length":  "da1:sha256:" + hash + ":18446744073709551616",
		"trailing data":       "da1:sha256:" + hash + ":1:extra",
	}

	for name, ref := range tests {
		t.Run(name, func(t *testing.T) {
			if _, ok := core.ParseRef(ref); ok {
				t.Fatalf("ParseRef(%q) unexpectedly succeeded", ref)
			}
		})
	}
}
