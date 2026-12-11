// Package usagetest is the shared conformance check for core.UsageStore
// implementations.
package usagetest

import (
	"context"
	"errors"
	"testing"

	"github.com/sentioxyz/da-store/da/core"
)

// Run checks create-if-absent, version-matched replace and record isolation
// between writers. indexerID must be unused in store.
func Run(t *testing.T, store core.UsageStore, indexerID uint64) {
	t.Helper()
	ctx := context.Background()
	if _, _, ok, err := store.LoadUsage(ctx, indexerID); err != nil || ok {
		t.Fatalf("missing LoadUsage = ok %t, err %v", ok, err)
	}
	record := core.UsageRecord{IndexerID: indexerID, StoredBytes: 100, Objects: 1, UpdatedMS: 1}
	if _, err := store.ReplaceUsage(ctx, record, "1"); !errors.Is(err, core.ErrCASConflict) {
		t.Fatalf("ReplaceUsage of a missing record error = %v, want CAS conflict", err)
	}
	version, err := store.CreateUsage(ctx, record)
	if err != nil || version == "" {
		t.Fatalf("CreateUsage version=%q error=%v", version, err)
	}
	if _, err := store.CreateUsage(ctx, record); !errors.Is(err, core.ErrCASConflict) {
		t.Fatalf("duplicate CreateUsage error = %v, want CAS conflict", err)
	}
	loaded, loadedVersion, ok, err := store.LoadUsage(ctx, indexerID)
	if err != nil || !ok || loadedVersion != version || loaded != record {
		t.Fatalf("LoadUsage = %+v version=%q ok=%t err=%v, want %+v at %q", loaded, loadedVersion, ok, err, record, version)
	}
	record.StoredBytes, record.Objects, record.UpdatedMS = 250, 2, 2
	newVersion, err := store.ReplaceUsage(ctx, record, version)
	if err != nil || newVersion == "" || newVersion == version {
		t.Fatalf("ReplaceUsage version=%q error=%v", newVersion, err)
	}
	if _, err := store.ReplaceUsage(ctx, record, version); !errors.Is(err, core.ErrCASConflict) {
		t.Fatalf("stale ReplaceUsage error = %v, want CAS conflict", err)
	}
	if _, err := store.ReplaceUsage(ctx, record, ""); !errors.Is(err, core.ErrCASConflict) {
		t.Fatalf("empty-version ReplaceUsage error = %v, want CAS conflict", err)
	}
	if loaded, _, _, _ := store.LoadUsage(ctx, indexerID); loaded != record {
		t.Fatalf("LoadUsage after replace = %+v, want %+v", loaded, record)
	}
	if _, _, ok, err := store.LoadUsage(ctx, indexerID+1); err != nil || ok {
		t.Fatalf("another writer's LoadUsage = ok %t, err %v", ok, err)
	}
}
