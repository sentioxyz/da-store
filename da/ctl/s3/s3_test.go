package s3_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob"
	memblob "github.com/sentioxyz/da-store/da/blob/mem"
	"github.com/sentioxyz/da-store/da/core"
	ctls3 "github.com/sentioxyz/da-store/da/ctl/s3"
	"github.com/sentioxyz/da-store/da/internal/archivetest"
	"github.com/sentioxyz/da-store/da/internal/objecttest"
	"github.com/sentioxyz/da-store/da/internal/s3test"
	"github.com/sentioxyz/da-store/da/internal/usagetest"
)

func environments(t *testing.T, fn func(t *testing.T, env *s3test.Env)) {
	t.Run("fake", func(t *testing.T) { fn(t, s3test.NewFakeEnv(t, false)) })
	t.Run("real", func(t *testing.T) { fn(t, s3test.Real(t)) })
}

func newStore(t *testing.T, env *s3test.Env) *ctls3.Store {
	t.Helper()
	store, err := ctls3.New(env.Client, env.ControlBucket, ctls3.WithKeyPrefix(s3test.Prefix(t)))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestStoreCAS(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		store := newStore(t, env)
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
		loaded, loadedVersion, ok, err := store.Load(ctx, key)
		if err != nil || !ok || loadedVersion != version || loaded.Epoch != 1 || !slices.Equal(loaded.Refs, []string{"r1"}) {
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
		if _, err := store.Replace(ctx, key, record, ""); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("empty-version Replace error = %v, want CAS conflict", err)
		}
		missing := core.PinKey{HolderID: "nobody", Purpose: key.Purpose, ScopeKey: "7"}
		if _, err := store.Replace(ctx, missing, record, version); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("Replace of missing key error = %v, want CAS conflict", err)
		}
	})
}

// TestConcurrentUnionOnOneKey drives the real lifecycle engine from several
// goroutines at one pin key: every ref must survive, and no call may give up.
// On R2 this also exercises the one-write-per-second-per-key limit.
func TestConcurrentUnionOnOneKey(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		ctx := context.Background()
		backend := memblob.New()
		store := newStore(t, env)
		engine := core.NewLifecycleEngine(backend, store)
		key := core.PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "contention"}
		const callers = 4
		refs := make([]string, callers)
		for index := range refs {
			refs[index] = seedPayload(t, backend, fmt.Appendf(nil, "payload-%d", index))
		}
		errs := make([]error, callers)
		var wait sync.WaitGroup
		for index := range callers {
			wait.Go(func() {
				result, err := engine.PinPayloads(ctx, key, []string{refs[index]})
				if err == nil && result.Results[0].Code != core.PinCodeOK {
					err = fmt.Errorf("pin code %v", result.Results[0].Code)
				}
				errs[index] = err
			})
		}
		wait.Wait()
		for index, err := range errs {
			if err != nil {
				t.Fatalf("caller %d: %v", index, err)
			}
		}
		record, _, ok, err := store.Load(ctx, key)
		if err != nil || !ok {
			t.Fatalf("Load = ok %t, err %v", ok, err)
		}
		for _, ref := range refs {
			if !slices.Contains(record.Refs, ref) {
				t.Fatalf("union lost %s: refs %v", ref, record.Refs)
			}
		}
	})
}

func seedPayload(t *testing.T, backend blob.Backend, payload []byte) string {
	t.Helper()
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}
	writer, err := backend.NewWriter(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := writer.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	return core.MintRef(core.ContentID{Hash: id.Hash, Length: id.Length})
}

func TestUsageStore(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		usagetest.Run(t, newStore(t, env), 7)
	})
}

func TestUsageAndPinsShareTheBucketWithoutColliding(t *testing.T) {
	env := s3test.NewFakeEnv(t, false)
	store := newStore(t, env)
	ctx := context.Background()
	if _, err := store.CreateUsage(ctx, core.UsageRecord{IndexerID: 7, StoredBytes: 1}); err != nil {
		t.Fatal(err)
	}
	if got := core.UsageObjectName(7); got != "usage/7" {
		t.Fatalf("UsageObjectName = %q", got)
	}
	key := core.PinKey{HolderID: "7", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "7"}
	if _, _, ok, err := store.Load(ctx, key); err != nil || ok {
		t.Fatalf("pin Load after CreateUsage = ok %t, err %v", ok, err)
	}
}

func TestGCStore(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		store := newStore(t, env)
		objecttest.Run(t, store)
		if n := store.SkippedNames(); n != 0 {
			t.Fatalf("skipped %d names, want 0", n)
		}
	})
}

func TestGCStoreSkipsJunkNames(t *testing.T) {
	env := s3test.NewFakeEnv(t, false)
	prefix := s3test.Prefix(t)
	store, err := ctls3.New(env.Client, env.ControlBucket, ctls3.WithKeyPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"pin/junk!", "obj/junk", "usage/junk"} {
		if _, err := env.Client.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: aws.String(env.ControlBucket), Key: aws.String(prefix + name), Body: strings.NewReader("not json"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	if err := store.ListPinRecords(ctx, func(core.PinRecord) error { t.Error("junk pin visited"); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := store.ListObjectRecords(ctx, func(core.ContentID, core.ObjectRecord) error { t.Error("junk object visited"); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := store.ListUsageRecords(ctx, func(core.UsageRecord) error { t.Error("junk usage visited"); return nil }); err != nil {
		t.Fatal(err)
	}
	if got := store.SkippedNames(); got != 3 {
		t.Fatalf("SkippedNames = %d, want 3", got)
	}
}

func TestGCStoreSkipsCorruptBodies(t *testing.T) {
	env := s3test.NewFakeEnv(t, false)
	prefix := s3test.Prefix(t)
	store, err := ctls3.New(env.Client, env.ControlBucket, ctls3.WithKeyPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	good := core.ContentID{Hash: [32]byte{2}, Length: 4}
	if _, err := store.CreateObject(ctx, good, core.ObjectRecord{LastPutMS: 1}); err != nil {
		t.Fatal(err)
	}
	pinKey := core.PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "7"}
	for _, name := range []string{
		"pin/" + pinKey.Encode(),
		core.ObjectName(core.ContentID{Hash: [32]byte{1}, Length: 3}),
		core.UsageObjectName(5),
	} {
		if _, err := env.Client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(env.ControlBucket), Key: aws.String(prefix + name), Body: strings.NewReader("not json"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.ListPinRecords(ctx, func(core.PinRecord) error { t.Error("corrupt pin visited"); return nil }); err != nil {
		t.Fatal(err)
	}
	var objects []core.ContentID
	if err := store.ListObjectRecords(ctx, func(id core.ContentID, _ core.ObjectRecord) error { objects = append(objects, id); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(objects) != 1 || objects[0] != good {
		t.Fatalf("objects = %v, want only the good record", objects)
	}
	if err := store.ListUsageRecords(ctx, func(core.UsageRecord) error { t.Error("corrupt usage visited"); return nil }); err != nil {
		t.Fatal(err)
	}
	if got := store.CorruptRecords(); got != 3 {
		t.Fatalf("CorruptRecords = %d, want 3", got)
	}
	if got := store.SkippedNames(); got != 0 {
		t.Fatalf("SkippedNames = %d, want 0", got)
	}
}

func TestArchiveStore(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		archivetest.Run(t, newStore(t, env))
	})
}

// TestArchiveQueueCorruptEntryStillListed: an outbox entry whose body does
// not decode still names a payload that needs archiving.
func TestArchiveQueueCorruptEntryStillListed(t *testing.T) {
	env := s3test.NewFakeEnv(t, false)
	prefix := s3test.Prefix(t)
	store, err := ctls3.New(env.Client, env.ControlBucket, ctls3.WithKeyPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	id := core.ContentID{Hash: [32]byte{1}, Length: 5}
	if _, err := env.Client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(env.ControlBucket), Key: aws.String(prefix + core.ArchiveEntryName(id)), Body: strings.NewReader("{not json"),
	}); err != nil {
		t.Fatal(err)
	}
	var listed []core.ContentID
	if err := store.ListArchiveQueue(context.Background(), func(got core.ContentID, entry core.ArchiveEntry) error {
		listed = append(listed, got)
		if entry.QueuedMS != 0 {
			t.Errorf("corrupt entry QueuedMS = %d, want 0", entry.QueuedMS)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0] != id {
		t.Fatalf("listed %v, want [%v]", listed, id)
	}
}
