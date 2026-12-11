// Package archivetest is the shared conformance suite of core.ArchiveStore:
// the archive outbox and the archiver lease.
package archivetest

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"testing"

	"github.com/sentioxyz/da-store/da/core"
)

// pager is enough entries to need a second list page on S3 (1000 keys).
const pager = 1005

func contentID(n int) core.ContentID {
	data := []byte(strconv.Itoa(n))
	return core.ContentID{Hash: sha256.Sum256(data), Length: uint64(len(data))}
}

// Run exercises store, which must be empty.
func Run(t *testing.T, store core.ArchiveStore) {
	ctx := context.Background()

	t.Run("queue", func(t *testing.T) {
		id := contentID(1)
		if err := store.EnqueueArchive(ctx, id, core.ArchiveEntry{QueuedMS: 10}); err != nil {
			t.Fatal(err)
		}
		// A second enqueue succeeds and keeps the first QueuedMS.
		if err := store.EnqueueArchive(ctx, id, core.ArchiveEntry{QueuedMS: 99}); err != nil {
			t.Fatalf("re-enqueue: %v", err)
		}
		got := list(t, store)
		if len(got) != 1 || got[id].QueuedMS != 10 {
			t.Fatalf("queue = %v, want only %v queued at 10", got, id)
		}
		if err := store.DeleteArchiveEntry(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := store.DeleteArchiveEntry(ctx, id); err != nil {
			t.Fatalf("delete of a missing entry: %v", err)
		}
		if got := list(t, store); len(got) != 0 {
			t.Fatalf("queue after delete = %v", got)
		}
		// Deleted, the entry can be queued again.
		if err := store.EnqueueArchive(ctx, id, core.ArchiveEntry{QueuedMS: 20}); err != nil {
			t.Fatal(err)
		}
		if got := list(t, store); got[id].QueuedMS != 20 {
			t.Fatalf("re-queued entry = %v", got)
		}
		if err := store.DeleteArchiveEntry(ctx, id); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("archived marker", func(t *testing.T) {
		id := contentID(2)
		if archived, err := store.IsArchived(ctx, id); err != nil || archived {
			t.Fatalf("IsArchived before marking = %t, %v", archived, err)
		}
		if err := store.MarkArchived(ctx, id, core.ArchivedMarker{ArchivedMS: 5}); err != nil {
			t.Fatal(err)
		}
		if err := store.MarkArchived(ctx, id, core.ArchivedMarker{ArchivedMS: 6}); err != nil {
			t.Fatalf("second MarkArchived: %v", err)
		}
		if archived, err := store.IsArchived(ctx, id); err != nil || !archived {
			t.Fatalf("IsArchived after marking = %t, %v", archived, err)
		}
		// Markers are not outbox entries.
		if _, listed := list(t, store)[id]; listed {
			t.Fatal("a marker was listed as an outbox entry")
		}
	})

	t.Run("listing", func(t *testing.T) {
		if testing.Short() {
			t.Skip("pages through many entries")
		}
		for n := range pager {
			if err := store.EnqueueArchive(ctx, contentID(n), core.ArchiveEntry{QueuedMS: int64(n) + 1}); err != nil {
				t.Fatalf("enqueue %d: %v", n, err)
			}
		}
		got := list(t, store)
		if len(got) != pager {
			t.Fatalf("listed %d entries, want %d", len(got), pager)
		}
		for n := range pager {
			if got[contentID(n)].QueuedMS != int64(n)+1 {
				t.Fatalf("entry %d listed as %+v", n, got[contentID(n)])
			}
		}
		for n := range pager {
			if err := store.DeleteArchiveEntry(ctx, contentID(n)); err != nil {
				t.Fatalf("delete %d: %v", n, err)
			}
		}
		if got := list(t, store); len(got) != 0 {
			t.Fatalf("%d entries left after deleting all", len(got))
		}
	})

	t.Run("lease", func(t *testing.T) {
		if _, _, ok, err := store.LoadArchiverLease(ctx); err != nil || ok {
			t.Fatalf("LoadArchiverLease on an empty store = ok %t, err %v", ok, err)
		}
		lease := core.SweeperLease{Holder: "a", ExpiresMS: 100}
		version, err := store.CreateArchiverLease(ctx, lease)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.CreateArchiverLease(ctx, lease); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("second CreateArchiverLease error = %v, want CAS conflict", err)
		}
		loaded, loadedVersion, ok, err := store.LoadArchiverLease(ctx)
		if err != nil || !ok || loaded != lease || loadedVersion != version {
			t.Fatalf("LoadArchiverLease = %+v %q %t %v", loaded, loadedVersion, ok, err)
		}
		next := core.SweeperLease{Holder: "b", ExpiresMS: 200}
		nextVersion, err := store.ReplaceArchiverLease(ctx, next, version)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.ReplaceArchiverLease(ctx, lease, version); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("stale ReplaceArchiverLease error = %v, want CAS conflict", err)
		}
		if _, err := store.ReplaceArchiverLease(ctx, lease, ""); !errors.Is(err, core.ErrCASConflict) {
			t.Fatalf("empty-version ReplaceArchiverLease error = %v, want CAS conflict", err)
		}
		if loaded, loadedVersion, _, _ := store.LoadArchiverLease(ctx); loaded != next || loadedVersion != nextVersion {
			t.Fatalf("LoadArchiverLease after replace = %+v %q", loaded, loadedVersion)
		}
	})
}

func list(t *testing.T, store core.ArchiveStore) map[core.ContentID]core.ArchiveEntry {
	t.Helper()
	got := map[core.ContentID]core.ArchiveEntry{}
	if err := store.ListArchiveQueue(context.Background(), func(id core.ContentID, entry core.ArchiveEntry) error {
		if _, dup := got[id]; dup {
			t.Errorf("entry %v listed twice", id)
		}
		got[id] = entry
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return got
}
