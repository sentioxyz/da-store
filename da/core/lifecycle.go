package core

import (
	"context"
	"errors"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob"
)

const pinCASRetries = 8

// PinCode is the transport-independent per-ref pin outcome taxonomy.
type PinCode uint8

const (
	PinCodeUnspecified PinCode = iota
	PinCodeOK
	PinCodeNotFound
	PinCodeReleased
)

// PinRefResult is aligned with one requested payload ref.
type PinRefResult struct {
	PayloadRef string
	Code       PinCode
	Message    string
}

// PinResult is the complete application-level pin outcome.
type PinResult struct {
	Results []PinRefResult
	Message string
}

// LifecycleEngine implements pin state transitions over a CAS PinStore.
type LifecycleEngine struct {
	backend blob.Backend
	pins    PinStore
	now     func() time.Time
	backoff func(context.Context, int) error
	archive ArchiveSync
}

// NewLifecycleEngine constructs a control-plane engine.
func NewLifecycleEngine(backend blob.Backend, pins PinStore) *LifecycleEngine {
	return &LifecycleEngine{
		backend: backend,
		pins:    pins,
		now:     time.Now,
		backoff: jitteredCASBackoff,
	}
}

// WithArchiveSync makes pins of the purposes in SyncArchivePurpose archive
// every pinned payload before the pin is written (tiered-storage design
// §5.4). A nil sync turns this off. It returns e for chaining and must be
// called before the engine serves pins.
func (e *LifecycleEngine) WithArchiveSync(sync ArchiveSync) *LifecycleEngine {
	e.archive = sync
	return e
}

// SyncArchivePurpose reports whether pins of purpose must have their
// payloads in the archive tier before they are acknowledged. Only ARCHIVE
// does: the Arbiter prunes consensus history once its ARCHIVE pin is OK.
func SyncArchivePurpose(purpose pb.PinPurpose) bool {
	return purpose == pb.PinPurpose_PIN_PURPOSE_ARCHIVE
}

// PinPayloads stats refs in parallel and makes only successful refs durable.
func (e *LifecycleEngine) PinPayloads(ctx context.Context, key PinKey, refs []string) (PinResult, error) {
	result := PinResult{Results: make([]PinRefResult, len(refs))}
	for index, ref := range refs {
		result.Results[index].PayloadRef = ref
	}

	type statResult struct {
		ok      bool
		message string
		err     error
	}
	stats := make([]statResult, len(refs))
	var wait sync.WaitGroup
	for index, ref := range refs {
		wait.Add(1)
		go func(index int, ref string) {
			defer wait.Done()
			id, ok := ParseRef(ref)
			if !ok {
				stats[index].message = "payload_ref was not minted by this store"
				return
			}
			info, err := e.backend.Stat(ctx, blob.ID{Hash: id.Hash, Length: id.Length})
			if err != nil {
				stats[index].err = err
				return
			}
			if !info.Exists {
				stats[index].message = "payload not found"
				return
			}
			if info.Size < 0 || uint64(info.Size) != id.Length {
				stats[index].err = errors.New("stored payload has unexpected size")
				return
			}
			stats[index].ok = true
		}(index, ref)
	}
	wait.Wait()

	successfulSet := make(map[string]struct{}, len(refs))
	successfulRefs := make([]string, 0, len(refs))
	missing := false
	for index, stat := range stats {
		if stat.err != nil {
			return PinResult{}, unavailable("stat payload for pin", stat.err)
		}
		if !stat.ok {
			missing = true
			result.Results[index].Code = PinCodeNotFound
			result.Results[index].Message = stat.message
			continue
		}
		if _, exists := successfulSet[refs[index]]; !exists {
			successfulSet[refs[index]] = struct{}{}
			successfulRefs = append(successfulRefs, refs[index])
		}
	}
	if missing {
		result.Message = "one or more payloads were not found"
	}
	if len(successfulRefs) == 0 {
		return result, nil
	}

	if e.archive != nil && SyncArchivePurpose(key.Purpose) {
		ids := make([]ContentID, 0, len(successfulRefs))
		for _, ref := range successfulRefs {
			id, _ := ParseRef(ref) // every successful ref parsed above
			ids = append(ids, id)
		}
		if err := e.archive(ctx, ids); err != nil {
			return PinResult{}, unavailable("archive payloads for pin", err)
		}
	}

	if err := e.union(ctx, key, successfulRefs); err != nil {
		return PinResult{}, err
	}
	for index := range result.Results {
		if stats[index].ok {
			result.Results[index].Code = PinCodeOK
		}
	}
	return result, nil
}

func (e *LifecycleEngine) union(ctx context.Context, key PinKey, refs []string) error {
	for attempt := 0; attempt <= pinCASRetries; attempt++ {
		record, version, exists, err := e.pins.Load(ctx, key)
		if err != nil {
			return unavailable("load pin", err)
		}

		now := e.now().UnixMilli()
		if !exists {
			next := newActiveRecord(key, 1, refs, now)
			_, err = e.pins.Create(ctx, key, next)
		} else if record.State == "released" {
			next := newActiveRecord(key, record.Epoch+1, refs, now)
			next.ReleaseSeq, next.ReleaseTokenSHA256 = record.ReleaseSeq, record.ReleaseTokenSHA256
			_, err = e.pins.Replace(ctx, key, next, version)
		} else if record.State == "active" {
			nextRefs, changed := unionRefs(record.Refs, refs)
			if !changed {
				return nil
			}
			record.Refs = nextRefs
			record.UpdatedMS = now
			_, err = e.pins.Replace(ctx, key, record, version)
		} else {
			return unavailable("load pin with invalid state", nil)
		}

		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrCASConflict) {
			return unavailable("write pin", err)
		}
		if attempt < pinCASRetries {
			if err := e.backoff(ctx, attempt); err != nil {
				return err
			}
		}
	}
	return unavailable("pin CAS retry limit exceeded", nil)
}

// ReleasePins atomically marks an active pin released. Missing and already
// released keys are idempotent success.
func (e *LifecycleEngine) ReleasePins(ctx context.Context, key PinKey) error {
	for attempt := 0; attempt <= pinCASRetries; attempt++ {
		record, version, exists, err := e.pins.Load(ctx, key)
		if err != nil {
			return unavailable("load pin for release", err)
		}
		if !exists || record.State == "released" {
			return nil
		}
		if record.State != "active" {
			return unavailable("load pin with invalid state", nil)
		}
		record.State = "released"
		record.UpdatedMS = e.now().UnixMilli()
		_, err = e.pins.Replace(ctx, key, record, version)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrCASConflict) {
			return unavailable("release pin", err)
		}
		if attempt < pinCASRetries {
			if err := e.backoff(ctx, attempt); err != nil {
				return err
			}
		}
	}
	return unavailable("release CAS retry limit exceeded", nil)
}

// ReleaseGuard is a verified release token's claim on the key's release
// watermark (da.proto ReleasePinsRequest.authority_jws).
type ReleaseGuard struct {
	// Seq is the token's release_seq; it must be positive.
	Seq uint64
	// TokenHash identifies the token for the identical-retry exception.
	TokenHash string
	// Enforce makes a stale or repeated token a no-op. Without it (dry_run)
	// the release goes ahead as an unguarded one would and only the outcome
	// is reported; the watermark still advances on an accepted seq.
	Enforce bool
}

// ReleaseOutcome is how a guarded release relates to the key's watermark.
type ReleaseOutcome uint8

const (
	// ReleaseAccepted: the seq is above the watermark, which now holds it.
	ReleaseAccepted ReleaseOutcome = iota + 1
	// ReleaseIdenticalRetry: the token is the one last accepted for this
	// key. Enforced, it returns OK without effect.
	ReleaseIdenticalRetry
	// ReleaseStale: the seq is at or below the watermark. Enforced, the
	// caller refuses the release.
	ReleaseStale
)

// ReleaseWrite names the conditional write a guarded release made.
type ReleaseWrite string

const (
	ReleaseWriteNone      ReleaseWrite = ""
	ReleaseWriteRelease   ReleaseWrite = "release"   // active -> released (with the watermark when accepted)
	ReleaseWriteWatermark ReleaseWrite = "watermark" // already released; only the watermark advanced
	ReleaseWriteTombstone ReleaseWrite = "tombstone" // absent key; released record created with the watermark
)

// ReleaseGuardResult reports a guarded release.
type ReleaseGuardResult struct {
	Outcome ReleaseOutcome
	Write   ReleaseWrite
}

// ReleasePinsGuarded releases key under guard, keeping the per-key release
// watermark in the pin record with the same CAS as the release itself.
func (e *LifecycleEngine) ReleasePinsGuarded(ctx context.Context, key PinKey, guard ReleaseGuard) (ReleaseGuardResult, error) {
	if guard.Seq == 0 {
		return ReleaseGuardResult{}, unavailable("guarded release without release_seq", nil)
	}
	for attempt := 0; attempt <= pinCASRetries; attempt++ {
		record, version, exists, err := e.pins.Load(ctx, key)
		if err != nil {
			return ReleaseGuardResult{}, unavailable("load pin for release", err)
		}
		if exists && record.State != "active" && record.State != "released" {
			return ReleaseGuardResult{}, unavailable("load pin with invalid state", nil)
		}
		outcome := ReleaseAccepted
		switch {
		case exists && guard.TokenHash != "" && record.ReleaseTokenSHA256 == guard.TokenHash:
			outcome = ReleaseIdenticalRetry
		case exists && guard.Seq <= record.ReleaseSeq:
			outcome = ReleaseStale
		}
		if guard.Enforce && outcome != ReleaseAccepted {
			return ReleaseGuardResult{Outcome: outcome}, nil
		}
		now := e.now().UnixMilli()
		write := ReleaseWriteNone
		if !exists {
			// outcome is Accepted: an absent key has no watermark.
			tombstone := PinRecord{
				Holder: key.HolderID, Purpose: int32(key.Purpose), Scope: key.ScopeKey,
				State: "released", Refs: []string{}, UpdatedMS: now,
				ReleaseSeq: guard.Seq, ReleaseTokenSHA256: guard.TokenHash,
			}
			_, err = e.pins.Create(ctx, key, tombstone)
			write = ReleaseWriteTombstone
		} else {
			next := record
			if record.State == "active" {
				next.State = "released"
				write = ReleaseWriteRelease
			}
			if outcome == ReleaseAccepted {
				next.ReleaseSeq, next.ReleaseTokenSHA256 = guard.Seq, guard.TokenHash
				if write == ReleaseWriteNone {
					write = ReleaseWriteWatermark
				}
			}
			if write == ReleaseWriteNone {
				return ReleaseGuardResult{Outcome: outcome}, nil
			}
			next.UpdatedMS = now
			_, err = e.pins.Replace(ctx, key, next, version)
		}
		if err == nil {
			return ReleaseGuardResult{Outcome: outcome, Write: write}, nil
		}
		if !errors.Is(err, ErrCASConflict) {
			return ReleaseGuardResult{}, unavailable("release pin", err)
		}
		if attempt < pinCASRetries {
			if err := e.backoff(ctx, attempt); err != nil {
				return ReleaseGuardResult{}, err
			}
		}
	}
	return ReleaseGuardResult{}, unavailable("release CAS retry limit exceeded", nil)
}

func newActiveRecord(key PinKey, epoch uint64, refs []string, nowMS int64) PinRecord {
	copyRefs := append([]string(nil), refs...)
	sort.Strings(copyRefs)
	return PinRecord{
		Holder:    key.HolderID,
		Purpose:   int32(key.Purpose),
		Scope:     key.ScopeKey,
		Epoch:     epoch,
		State:     "active",
		Refs:      copyRefs,
		UpdatedMS: nowMS,
	}
}

func unionRefs(current, additions []string) ([]string, bool) {
	seen := make(map[string]struct{}, len(current)+len(additions))
	result := make([]string, 0, len(current)+len(additions))
	for _, ref := range current {
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		result = append(result, ref)
	}
	changed := false
	for _, ref := range additions {
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		result = append(result, ref)
		changed = true
	}
	if !changed {
		return current, false
	}
	sort.Strings(result)
	return result, true
}

func jitteredCASBackoff(ctx context.Context, attempt int) error {
	ceiling := time.Millisecond << min(attempt, 5)
	delay := time.Duration(rand.Int64N(int64(ceiling) + 1))
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
