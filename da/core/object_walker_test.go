package core

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
)

func TestControlWalkerSkipsJunkAndVanishedRecords(t *testing.T) {
	pinKey := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "7"}
	goodPin := "pin/" + pinKey.Encode()
	goodObject := ObjectName(ContentID{Hash: [32]byte{1}, Length: 3})
	goodUsage := UsageObjectName(5)
	vanished := UsageObjectName(6)
	names := map[string][]string{
		"pin/":   {goodPin, "pin/not base64!", "pin/" + "AAAA", "pin/" + pinKey.Encode() + "AA"},
		"obj/":   {goodObject, "obj/junk", "obj/" + strings.Repeat("0", 64) + ":0"},
		"usage/": {goodUsage, "usage/x", "usage/05", vanished},
	}
	walker := &ControlWalker{
		Names: func(_ context.Context, prefix string, fn func(string) error) error {
			for _, name := range names[prefix] {
				if err := fn(name); err != nil {
					return err
				}
			}
			return nil
		},
		Load: func(_ context.Context, name, kind string, value any) (string, bool, error) {
			if name == vanished {
				return "", false, nil
			}
			switch v := value.(type) {
			case *PinRecord:
				v.Scope = "7"
			case *ObjectRecord:
				v.LastPutMS = 1
			case *UsageRecord:
				v.IndexerID = 5
			}
			return "1", true, nil
		},
	}
	ctx := context.Background()
	var pins, objects, usages int
	if err := walker.ListPinRecords(ctx, func(PinRecord) error { pins++; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := walker.ListObjectRecords(ctx, func(ContentID, ObjectRecord) error { objects++; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := walker.ListUsageRecords(ctx, func(UsageRecord) error { usages++; return nil }); err != nil {
		t.Fatal(err)
	}
	if pins != 1 || objects != 1 || usages != 1 {
		t.Fatalf("visited pins=%d objects=%d usages=%d, want 1 each", pins, objects, usages)
	}
	// 3 junk pin names, 2 junk obj names, 2 junk usage names; the vanished
	// record is skipped but not counted.
	if got := walker.SkippedNames(); got != 7 {
		t.Fatalf("SkippedNames = %d, want 7", got)
	}
}

func TestControlWalkerSkipsCorruptBodiesAndPropagatesOtherErrors(t *testing.T) {
	pinKey := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "7"}
	corruptPin := "pin/" + pinKey.Encode()
	corruptObject := ObjectName(ContentID{Hash: [32]byte{1}, Length: 3})
	goodObject := ObjectName(ContentID{Hash: [32]byte{2}, Length: 4})
	corruptUsage := UsageObjectName(5)
	brokenUsage := UsageObjectName(6)
	ioErr := errors.New("connection reset")
	names := map[string][]string{
		"pin/":   {corruptPin},
		"obj/":   {corruptObject, goodObject},
		"usage/": {corruptUsage},
	}
	walker := &ControlWalker{
		Names: func(_ context.Context, prefix string, fn func(string) error) error {
			for _, name := range names[prefix] {
				if err := fn(name); err != nil {
					return err
				}
			}
			return nil
		},
		Load: func(_ context.Context, name, kind string, value any) (string, bool, error) {
			switch name {
			case brokenUsage:
				return "", false, MarkCorrupt(ioErr)
			case goodObject:
				return "1", true, nil
			}
			return "", false, MarkCorrupt(json.Unmarshal([]byte("not json"), value))
		},
	}
	ctx := context.Background()
	var pins, objects, usages int
	if err := walker.ListPinRecords(ctx, func(PinRecord) error { pins++; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := walker.ListObjectRecords(ctx, func(ContentID, ObjectRecord) error { objects++; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := walker.ListUsageRecords(ctx, func(UsageRecord) error { usages++; return nil }); err != nil {
		t.Fatal(err)
	}
	if pins != 0 || objects != 1 || usages != 0 {
		t.Fatalf("visited pins=%d objects=%d usages=%d, want 0/1/0", pins, objects, usages)
	}
	if got := walker.CorruptRecords(); got != 3 {
		t.Fatalf("CorruptRecords = %d, want 3", got)
	}
	if got := walker.SkippedNames(); got != 0 {
		t.Fatalf("SkippedNames = %d, want 0", got)
	}

	names["usage/"] = []string{brokenUsage}
	if err := walker.ListUsageRecords(ctx, func(UsageRecord) error { return nil }); !errors.Is(err, ioErr) || errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("I/O error: err = %v, want it propagated unmarked", err)
	}
}

func TestMarkCorrupt(t *testing.T) {
	var record ObjectRecord
	for _, body := range []string{"not json", `{"last_put_ms":"x"}`, ""} {
		err := json.NewDecoder(strings.NewReader(body)).Decode(&record)
		if !errors.Is(MarkCorrupt(err), ErrCorruptRecord) {
			t.Errorf("body %q: %v not marked corrupt", body, err)
		}
	}
	if errors.Is(MarkCorrupt(io.ErrUnexpectedEOF), ErrCorruptRecord) {
		t.Error("a truncated read was marked corrupt")
	}
}
