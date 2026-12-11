package core

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestObjectNameRoundTrip(t *testing.T) {
	id := ContentID{Hash: [32]byte(bytes.Repeat([]byte{0xab}, 32)), Length: 296}
	name := ObjectName(id)
	if want := "obj/" + strings.Repeat("ab", 32) + ":296"; name != want {
		t.Fatalf("ObjectName = %q, want %q", name, want)
	}
	if got, ok := ParseObjectName(name); !ok || got != id {
		t.Fatalf("ParseObjectName(%q) = %+v, %t", name, got, ok)
	}
	hash := strings.Repeat("ab", 32)
	for _, bad := range []string{"obj/xyz:1", "obj/" + hash + ":0", "pin/" + hash + ":1", "obj/" + hash, "obj/" + strings.ToUpper(hash) + ":1", "obj/" + hash + ":01"} {
		if _, ok := ParseObjectName(bad); ok {
			t.Errorf("ParseObjectName(%q) accepted", bad)
		}
	}
}

func TestLeaseExpired(t *testing.T) {
	const last, lease = int64(1_000_000), uint64(600_000)
	grace := time.Hour
	edge := last + int64(lease) + grace.Milliseconds()
	if LeaseExpired(last, edge-1, lease, grace) {
		t.Fatal("expired one millisecond early")
	}
	if !LeaseExpired(last, edge, lease, grace) {
		t.Fatal("not expired at the boundary")
	}
}
