package gcs

import (
	"context"
	"errors"
	"testing"

	"cloud.google.com/go/storage"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/internal/gcstest"
	"github.com/sentioxyz/da-store/da/internal/objecttest"
)

// TestRealGCSStoreCAS mirrors TestStoreCASAndCanonicalObjectName against a
// real control bucket. Skipped unless DA_REAL_GCS_PROJECT is set.
func TestRealGCSStoreCAS(t *testing.T) {
	env := gcstest.New(t)
	bucket := env.TempBucket(t, "control")
	store, err := New(env.Client, bucket)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	key := core.PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "7"}
	record := core.PinRecord{Holder: "arbiter", Purpose: int32(key.Purpose), Scope: "7", Epoch: 1, State: "active", Refs: []string{"r1"}}

	if _, _, ok, err := store.Load(ctx, key); err != nil || ok {
		t.Fatalf("missing Load = ok %t, err %v", ok, err)
	}
	version, err := store.Create(ctx, key, record)
	if err != nil || version == "" {
		t.Fatalf("Create version=%q error=%v", version, err)
	}
	if _, err := store.Create(ctx, key, record); !errors.Is(err, core.ErrCASConflict) {
		t.Fatalf("duplicate Create error = %v, want CAS conflict", err)
	}
	if _, err := env.Client.Bucket(bucket).Object(ObjectName(key)).Attrs(ctx); err != nil {
		t.Fatalf("canonical object %q missing: %v", ObjectName(key), err)
	}
	if _, err := env.Client.Bucket(bucket).Object("ctl/" + ObjectName(key)).Attrs(ctx); !errors.Is(err, storage.ErrObjectNotExist) {
		t.Fatalf("non-canonical ctl prefix object: err = %v, want not-exist", err)
	}

	loaded, loadedVersion, ok, err := store.Load(ctx, key)
	if err != nil || !ok || loadedVersion != version || loaded.Epoch != 1 || loaded.Refs[0] != "r1" {
		t.Fatalf("Load = %+v version=%q ok=%t err=%v", loaded, loadedVersion, ok, err)
	}
	record.State = "released"
	newVersion, err := store.Replace(ctx, key, record, version)
	if err != nil || newVersion == version {
		t.Fatalf("Replace version=%q error=%v", newVersion, err)
	}
	if _, err := store.Replace(ctx, key, record, version); !errors.Is(err, core.ErrCASConflict) {
		t.Fatalf("stale Replace error = %v, want CAS conflict", err)
	}
}

// TestRealGCSGCStore runs the GC store conformance check against a real
// control bucket. Skipped unless DA_REAL_GCS_PROJECT is set.
func TestRealGCSGCStore(t *testing.T) {
	env := gcstest.New(t)
	store, err := New(env.Client, env.TempBucket(t, "control"))
	if err != nil {
		t.Fatal(err)
	}
	objecttest.Run(t, store)
}
