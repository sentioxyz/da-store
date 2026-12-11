package mem

import (
	"context"
	"errors"
	"testing"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/internal/archivetest"
	"github.com/sentioxyz/da-store/da/internal/objecttest"
	"github.com/sentioxyz/da-store/da/internal/usagetest"
)

func TestStoreCASAndCopies(t *testing.T) {
	ctx := context.Background()
	store := New()
	key := core.PinKey{HolderID: "holder", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "9"}

	if _, _, ok, err := store.Load(ctx, key); err != nil || ok {
		t.Fatalf("initial Load = ok %t, err %v", ok, err)
	}
	record := core.PinRecord{Holder: "holder", Purpose: int32(key.Purpose), Scope: "9", Epoch: 1, State: "active", Refs: []string{"r1"}}
	version, err := store.Create(ctx, key, record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(ctx, key, record); !errors.Is(err, core.ErrCASConflict) {
		t.Fatalf("duplicate Create error = %v, want CAS conflict", err)
	}

	loaded, loadedVersion, ok, err := store.Load(ctx, key)
	if err != nil || !ok || loadedVersion != version {
		t.Fatalf("Load = %+v, version %q, ok %t, err %v", loaded, loadedVersion, ok, err)
	}
	loaded.Refs[0] = "mutated"
	loadedAgain, _, _, _ := store.Load(ctx, key)
	if loadedAgain.Refs[0] != "r1" {
		t.Fatalf("caller mutated stored refs: %+v", loadedAgain.Refs)
	}

	record.Refs = append(record.Refs, "r2")
	newVersion, err := store.Replace(ctx, key, record, version)
	if err != nil || newVersion == version {
		t.Fatalf("Replace version = %q, err %v", newVersion, err)
	}
	if _, err := store.Replace(ctx, key, record, version); !errors.Is(err, core.ErrCASConflict) {
		t.Fatalf("stale Replace error = %v, want CAS conflict", err)
	}
}

func TestUsageStore(t *testing.T) {
	usagetest.Run(t, New(), 7)
}

func TestGCStore(t *testing.T) {
	objecttest.Run(t, New())
}

func TestArchiveStore(t *testing.T) {
	archivetest.Run(t, New())
}
