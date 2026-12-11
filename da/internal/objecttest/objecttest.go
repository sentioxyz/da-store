// Package objecttest is the shared conformance check for core.GCStore
// implementations.
package objecttest

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/core"
)

// pager is the number of object records seeded to force a second list page
// (stores page at 1000).
const pager = 1005

func contentID(n int) core.ContentID {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(n))
	return core.ContentID{Hash: sha256.Sum256(buf[:]), Length: uint64(n) + 1}
}

// Run checks the object and lease CAS seams and the three listers. store
// must be empty, and no other writer may use it during the run.
func Run(t *testing.T, store core.GCStore) {
	t.Helper()
	ctx := context.Background()

	t.Run("object CAS", func(t *testing.T) {
		id := contentID(1 << 20)
		if _, _, ok, err := store.LoadObject(ctx, id); err != nil || ok {
			t.Fatalf("missing LoadObject = ok %t, err %v", ok, err)
		}
		record := core.ObjectRecord{OwnerSinceMS: 5, LastPutMS: 6}
		if _, err := store.ReplaceObject(ctx, id, record, "1"); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("ReplaceObject of a missing record error = %v, want CAS conflict", err)
		}
		version, err := store.CreateObject(ctx, id, record)
		if err != nil || version == "" {
			t.Fatalf("CreateObject version=%q error=%v", version, err)
		}
		if _, err := store.CreateObject(ctx, id, record); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("duplicate CreateObject error = %v, want CAS conflict", err)
		}
		loaded, loadedVersion, ok, err := store.LoadObject(ctx, id)
		if err != nil || !ok || loadedVersion != version || loaded.Owner != nil || loaded.OwnerSinceMS != 5 || loaded.LastPutMS != 6 {
			t.Fatalf("LoadObject = %+v version=%q ok=%t err=%v", loaded, loadedVersion, ok, err)
		}
		zero := uint64(0)
		record.Owner, record.LastPutMS = &zero, 9
		newVersion, err := store.ReplaceObject(ctx, id, record, version)
		if err != nil || newVersion == "" || newVersion == version {
			t.Fatalf("ReplaceObject version=%q error=%v", newVersion, err)
		}
		if _, err := store.ReplaceObject(ctx, id, record, version); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("stale ReplaceObject error = %v, want CAS conflict", err)
		}
		if _, err := store.ReplaceObject(ctx, id, record, ""); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("empty-version ReplaceObject error = %v, want CAS conflict", err)
		}
		loaded, _, _, _ = store.LoadObject(ctx, id)
		if loaded.Owner == nil || *loaded.Owner != 0 || loaded.LastPutMS != 9 {
			t.Fatalf("owner 0 did not round-trip: %+v", loaded)
		}
		if _, err := store.ReplaceObject(ctx, id, core.ObjectRecord{}, newVersion); err != nil {
			t.Fatal(err)
		}
		loaded, _, _, _ = store.LoadObject(ctx, id)
		if loaded.Owner != nil {
			t.Fatalf("nil owner became %d", *loaded.Owner)
		}
	})

	t.Run("sweeper lease CAS", func(t *testing.T) {
		if _, _, ok, err := store.LoadSweeperLease(ctx); err != nil || ok {
			t.Fatalf("missing LoadSweeperLease = ok %t, err %v", ok, err)
		}
		lease := core.SweeperLease{Holder: "a", ExpiresMS: 100}
		if _, err := store.ReplaceSweeperLease(ctx, lease, "1"); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("ReplaceSweeperLease of a missing lease error = %v, want CAS conflict", err)
		}
		version, err := store.CreateSweeperLease(ctx, lease)
		if err != nil || version == "" {
			t.Fatalf("CreateSweeperLease version=%q error=%v", version, err)
		}
		if _, err := store.CreateSweeperLease(ctx, lease); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("duplicate CreateSweeperLease error = %v, want CAS conflict", err)
		}
		loaded, loadedVersion, ok, err := store.LoadSweeperLease(ctx)
		if err != nil || !ok || loadedVersion != version || loaded != lease {
			t.Fatalf("LoadSweeperLease = %+v version=%q ok=%t err=%v", loaded, loadedVersion, ok, err)
		}
		lease = core.SweeperLease{Holder: "b", ExpiresMS: 200}
		newVersion, err := store.ReplaceSweeperLease(ctx, lease, version)
		if err != nil || newVersion == "" || newVersion == version {
			t.Fatalf("ReplaceSweeperLease version=%q error=%v", newVersion, err)
		}
		if _, err := store.ReplaceSweeperLease(ctx, lease, version); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("stale ReplaceSweeperLease error = %v, want CAS conflict", err)
		}
		if _, err := store.ReplaceSweeperLease(ctx, lease, ""); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("empty-version ReplaceSweeperLease error = %v, want CAS conflict", err)
		}
		if loaded, _, _, _ := store.LoadSweeperLease(ctx); loaded != lease {
			t.Fatalf("LoadSweeperLease after replace = %+v, want %+v", loaded, lease)
		}
	})

	t.Run("listing", func(t *testing.T) {
		// The CAS subtests left one object (contentID(1<<20)) and the lease.
		wantObjects := map[core.ContentID]core.ObjectRecord{}
		loaded, _, _, _ := store.LoadObject(ctx, contentID(1<<20))
		wantObjects[contentID(1<<20)] = loaded
		for n := range pager {
			id := contentID(n)
			record := core.ObjectRecord{OwnerSinceMS: int64(n), LastPutMS: int64(n) + 1}
			if _, err := store.CreateObject(ctx, id, record); err != nil {
				t.Fatalf("CreateObject %d: %v", n, err)
			}
			wantObjects[id] = record
		}
		var wantPins []string
		for _, scope := range []string{"1", "2", "3"} {
			key := core.PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: scope}
			record := core.PinRecord{Holder: "arbiter", Purpose: int32(key.Purpose), Scope: scope, Epoch: 1, State: "active"}
			if _, err := createPin(ctx, store, key, record); err != nil {
				t.Fatalf("create pin: %v", err)
			}
			wantPins = append(wantPins, scope)
		}
		var wantUsage []uint64
		for _, indexer := range []uint64{0, 4, 17} {
			if _, err := store.CreateUsage(ctx, core.UsageRecord{IndexerID: indexer, StoredBytes: indexer + 1, Objects: 1}); err != nil {
				t.Fatalf("CreateUsage: %v", err)
			}
			wantUsage = append(wantUsage, indexer)
		}

		gotObjects := map[core.ContentID]core.ObjectRecord{}
		err := store.ListObjectRecords(ctx, func(id core.ContentID, record core.ObjectRecord) error {
			if _, dup := gotObjects[id]; dup {
				t.Errorf("object %x listed twice", id.Hash)
			}
			gotObjects[id] = record
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(gotObjects) != len(wantObjects) {
			t.Fatalf("listed %d objects, want %d", len(gotObjects), len(wantObjects))
		}
		for id, want := range wantObjects {
			got, ok := gotObjects[id]
			if !ok || got.OwnerSinceMS != want.OwnerSinceMS || got.LastPutMS != want.LastPutMS || (got.Owner == nil) != (want.Owner == nil) {
				t.Fatalf("object %x listed as %+v (present %t), want %+v", id.Hash, got, ok, want)
			}
		}

		var gotPins []string
		if err := store.ListPinRecords(ctx, func(record core.PinRecord) error {
			gotPins = append(gotPins, record.Scope)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		slices.Sort(gotPins)
		if !slices.Equal(gotPins, wantPins) {
			t.Fatalf("listed pins %v, want %v", gotPins, wantPins)
		}

		var gotUsage []uint64
		if err := store.ListUsageRecords(ctx, func(record core.UsageRecord) error {
			if record.StoredBytes != record.IndexerID+1 {
				t.Errorf("usage record %+v does not match its writer", record)
			}
			gotUsage = append(gotUsage, record.IndexerID)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		slices.Sort(gotUsage)
		if !slices.Equal(gotUsage, wantUsage) {
			t.Fatalf("listed usage %v, want %v", gotUsage, wantUsage)
		}

		stop := errors.New("stop")
		if err := store.ListUsageRecords(ctx, func(core.UsageRecord) error { return stop }); !errors.Is(err, stop) {
			t.Fatalf("callback error not propagated: %v", err)
		}
	})
}

func createPin(ctx context.Context, store core.GCStore, key core.PinKey, record core.PinRecord) (string, error) {
	pins, ok := store.(core.PinStore)
	if !ok {
		return "", errors.New("store is not a core.PinStore")
	}
	return pins.Create(ctx, key, record)
}
