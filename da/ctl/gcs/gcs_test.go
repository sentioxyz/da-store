package gcs

import (
	"context"
	"errors"
	"testing"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/internal/objecttest"
	"github.com/sentioxyz/da-store/da/internal/usagetest"
)

func TestStoreCASAndCanonicalObjectName(t *testing.T) {
	fake, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Stop()
	const bucket = "control"
	fake.CreateBucket(bucket)
	client := fake.Client()
	defer client.Close()
	store, err := New(client, bucket)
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
	if _, err := fake.GetObject(bucket, ObjectName(key)); err != nil {
		t.Fatalf("canonical object %q missing: %v", ObjectName(key), err)
	}
	if _, err := fake.GetObject(bucket, "ctl/"+ObjectName(key)); err == nil {
		t.Fatalf("non-canonical ctl prefix object exists")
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

func TestUsageStore(t *testing.T) {
	fake, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Stop()
	const bucket = "control"
	fake.CreateBucket(bucket)
	client := fake.Client()
	defer client.Close()
	store, err := New(client, bucket)
	if err != nil {
		t.Fatal(err)
	}
	usagetest.Run(t, store, 7)
	if _, err := fake.GetObject(bucket, core.UsageObjectName(7)); err != nil {
		t.Fatalf("usage object %q missing: %v", core.UsageObjectName(7), err)
	}
}

func TestGCStore(t *testing.T) {
	fake, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Stop()
	const bucket = "control"
	fake.CreateBucket(bucket)
	client := fake.Client()
	defer client.Close()
	store, err := New(client, bucket)
	if err != nil {
		t.Fatal(err)
	}
	objecttest.Run(t, store)
	if _, err := fake.GetObject(bucket, core.SweeperLeaseObjectName); err != nil {
		t.Fatalf("lease object missing: %v", err)
	}
}

func TestGCStoreSkipsCorruptBodies(t *testing.T) {
	fake, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Stop()
	const bucket = "control"
	fake.CreateBucket(bucket)
	client := fake.Client()
	defer client.Close()
	store, err := New(client, bucket)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	good := core.ContentID{Hash: [32]byte{2}, Length: 4}
	if _, err := store.CreateObject(ctx, good, core.ObjectRecord{LastPutMS: 1}); err != nil {
		t.Fatal(err)
	}
	fake.CreateObject(fakestorage.Object{
		ObjectAttrs: fakestorage.ObjectAttrs{BucketName: bucket, Name: core.ObjectName(core.ContentID{Hash: [32]byte{1}, Length: 3})},
		Content:     []byte("not json"),
	})
	var objects []core.ContentID
	if err := store.ListObjectRecords(ctx, func(id core.ContentID, _ core.ObjectRecord) error { objects = append(objects, id); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(objects) != 1 || objects[0] != good {
		t.Fatalf("objects = %v, want only the good record", objects)
	}
	if got := store.CorruptRecords(); got != 1 {
		t.Fatalf("CorruptRecords = %d, want 1", got)
	}
}
