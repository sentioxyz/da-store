package core

import (
	"encoding/base64"
	"encoding/binary"
	"testing"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
)

func TestPinKeyEncodeCanonicalAndInjective(t *testing.T) {
	key := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "42"}
	decoded, err := base64.RawURLEncoding.DecodeString(key.Encode())
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, 0, 21)
	want = binary.BigEndian.AppendUint32(want, 7)
	want = append(want, "arbiter"...)
	want = binary.BigEndian.AppendUint32(want, uint32(pb.PinPurpose_PIN_PURPOSE_REPLAY))
	want = binary.BigEndian.AppendUint32(want, 2)
	want = append(want, "42"...)
	if string(decoded) != string(want) {
		t.Fatalf("decoded key = %x, want %x", decoded, want)
	}

	a := PinKey{HolderID: "a", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: "b/c"}
	b := PinKey{HolderID: "a/b", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: "c"}
	if a.Encode() == b.Encode() {
		t.Fatalf("ambiguous keys encoded identically: %q", a.Encode())
	}
}
