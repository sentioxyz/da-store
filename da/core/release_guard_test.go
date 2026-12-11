package core

import (
	"context"
	"fmt"
	"sync"
	"testing"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	blobmem "github.com/sentioxyz/da-store/da/blob/mem"
)

func guard(seq uint64, hash string, enforce bool) ReleaseGuard {
	return ReleaseGuard{Seq: seq, TokenHash: hash, Enforce: enforce}
}

func TestReleaseGuardedWatermarkSurvivesRepin(t *testing.T) {
	ctx := context.Background()
	backend := blobmem.New()
	pins := newTestPinStore()
	engine := NewLifecycleEngine(backend, pins)
	key := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "8"}
	refs := seedPinPayloads(t, backend, []byte("one"))
	if _, err := engine.PinPayloads(ctx, key, refs); err != nil {
		t.Fatal(err)
	}

	got, err := engine.ReleasePinsGuarded(ctx, key, guard(10, "t10", true))
	if err != nil || got != (ReleaseGuardResult{Outcome: ReleaseAccepted, Write: ReleaseWriteRelease}) {
		t.Fatalf("first release = %+v, %v", got, err)
	}
	record, _, _, _ := pins.Load(ctx, key)
	if record.State != "released" || record.ReleaseSeq != 10 || record.ReleaseTokenSHA256 != "t10" {
		t.Fatalf("released record = %+v", record)
	}

	// The identical token is a no-op; a stale one is refused.
	if got, _ := engine.ReleasePinsGuarded(ctx, key, guard(10, "t10", true)); got.Outcome != ReleaseIdenticalRetry || got.Write != ReleaseWriteNone {
		t.Fatalf("identical retry = %+v", got)
	}
	if got, _ := engine.ReleasePinsGuarded(ctx, key, guard(10, "other", true)); got.Outcome != ReleaseStale {
		t.Fatalf("same seq, other token = %+v", got)
	}

	// Re-pinning keeps the watermark: the old token cannot release the new epoch.
	if _, err := engine.PinPayloads(ctx, key, refs); err != nil {
		t.Fatal(err)
	}
	record, _, _, _ = pins.Load(ctx, key)
	if record.State != "active" || record.Epoch != 2 || record.ReleaseSeq != 10 || record.ReleaseTokenSHA256 != "t10" {
		t.Fatalf("re-pinned record = %+v", record)
	}
	if got, _ := engine.ReleasePinsGuarded(ctx, key, guard(9, "t9", true)); got.Outcome != ReleaseStale {
		t.Fatalf("stale against re-pin = %+v", got)
	}
	if got, _ := engine.ReleasePinsGuarded(ctx, key, guard(10, "t10", true)); got.Outcome != ReleaseIdenticalRetry {
		t.Fatalf("identical replay against re-pin = %+v", got)
	}
	record, _, _, _ = pins.Load(ctx, key)
	if record.State != "active" {
		t.Fatalf("an enforced stale or repeated token released the re-pin: %+v", record)
	}

	// A higher seq releases; on an already released key it only advances the watermark.
	if got, _ := engine.ReleasePinsGuarded(ctx, key, guard(11, "t11", true)); got != (ReleaseGuardResult{Outcome: ReleaseAccepted, Write: ReleaseWriteRelease}) {
		t.Fatalf("release of re-pin = %+v", got)
	}
	if got, _ := engine.ReleasePinsGuarded(ctx, key, guard(12, "t12", true)); got != (ReleaseGuardResult{Outcome: ReleaseAccepted, Write: ReleaseWriteWatermark}) {
		t.Fatalf("re-release = %+v", got)
	}
	record, _, _, _ = pins.Load(ctx, key)
	if record.ReleaseSeq != 12 || record.Epoch != 2 {
		t.Fatalf("record = %+v", record)
	}
}

func TestReleaseGuardedTombstonesAnAbsentKey(t *testing.T) {
	ctx := context.Background()
	backend := blobmem.New()
	pins := newTestPinStore()
	engine := NewLifecycleEngine(backend, pins)
	key := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_SEQUENCED, ScopeKey: "77"}
	got, err := engine.ReleasePinsGuarded(ctx, key, guard(5, "t5", true))
	if err != nil || got != (ReleaseGuardResult{Outcome: ReleaseAccepted, Write: ReleaseWriteTombstone}) {
		t.Fatalf("release of absent key = %+v, %v", got, err)
	}
	record, _, ok, _ := pins.Load(ctx, key)
	if !ok || record.State != "released" || record.Epoch != 0 || record.ReleaseSeq != 5 {
		t.Fatalf("tombstone = %+v ok=%t", record, ok)
	}
	refs := seedPinPayloads(t, backend, []byte("late"))
	if _, err := engine.PinPayloads(ctx, key, refs); err != nil {
		t.Fatal(err)
	}
	record, _, _, _ = pins.Load(ctx, key)
	if record.State != "active" || record.Epoch != 1 || record.ReleaseSeq != 5 {
		t.Fatalf("pin after tombstone = %+v", record)
	}
	if got, _ := engine.ReleasePinsGuarded(ctx, key, guard(4, "t4", true)); got.Outcome != ReleaseStale {
		t.Fatalf("token older than the tombstone = %+v", got)
	}
}

func TestReleaseGuardedDryRunReleasesAndReports(t *testing.T) {
	ctx := context.Background()
	backend := blobmem.New()
	pins := newTestPinStore()
	engine := NewLifecycleEngine(backend, pins)
	key := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_AUDIT, ScopeKey: "3"}
	refs := seedPinPayloads(t, backend, []byte("x"))
	if _, err := engine.PinPayloads(ctx, key, refs); err != nil {
		t.Fatal(err)
	}
	if got, _ := engine.ReleasePinsGuarded(ctx, key, guard(10, "t10", false)); got.Outcome != ReleaseAccepted {
		t.Fatalf("dry_run release = %+v", got)
	}
	if _, err := engine.PinPayloads(ctx, key, refs); err != nil {
		t.Fatal(err)
	}
	// Stale in dry_run: reported, still released, watermark unchanged.
	got, err := engine.ReleasePinsGuarded(ctx, key, guard(3, "t3", false))
	if err != nil || got != (ReleaseGuardResult{Outcome: ReleaseStale, Write: ReleaseWriteRelease}) {
		t.Fatalf("dry_run stale = %+v, %v", got, err)
	}
	record, _, _, _ := pins.Load(ctx, key)
	if record.State != "released" || record.ReleaseSeq != 10 || record.ReleaseTokenSHA256 != "t10" {
		t.Fatalf("record = %+v", record)
	}
}

func TestReleaseGuardedRefusesZeroSeq(t *testing.T) {
	engine := NewLifecycleEngine(blobmem.New(), newTestPinStore())
	if _, err := engine.ReleasePinsGuarded(context.Background(), PinKey{HolderID: "a", Purpose: 1, ScopeKey: "1"}, guard(0, "", true)); err == nil {
		t.Fatal("guarded release without a seq accepted")
	}
}

// Two store replicas race on one key with different seqs: exactly the
// higher one ends up as the watermark and nothing is lost.
func TestReleaseGuardedConcurrentReplicas(t *testing.T) {
	ctx := context.Background()
	backend := blobmem.New()
	pins := newTestPinStore()
	key := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "1"}
	refs := seedPinPayloads(t, backend, []byte("race"))
	if _, err := NewLifecycleEngine(backend, pins).PinPayloads(ctx, key, refs); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 20; round++ {
		base := uint64(round*2 + 1)
		engines := []*LifecycleEngine{NewLifecycleEngine(backend, pins), NewLifecycleEngine(backend, pins)}
		results := make([]ReleaseGuardResult, 2)
		var wait sync.WaitGroup
		start := make(chan struct{})
		for index := range engines {
			wait.Add(1)
			go func(index int) {
				defer wait.Done()
				<-start
				result, err := engines[index].ReleasePinsGuarded(ctx, key, guard(base+uint64(index), fmt.Sprint(base+uint64(index)), true))
				if err != nil {
					t.Error(err)
				}
				results[index] = result
			}(index)
		}
		close(start)
		wait.Wait()
		record, _, _, _ := pins.Load(ctx, key)
		if record.ReleaseSeq != base+1 {
			t.Fatalf("round %d: watermark %d, want %d (results %+v)", round, record.ReleaseSeq, base+1, results)
		}
		if results[1].Outcome != ReleaseAccepted {
			t.Fatalf("round %d: the higher seq was not accepted: %+v", round, results)
		}
	}
}
