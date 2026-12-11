package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"sync"
	"testing"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob"
	blobmem "github.com/sentioxyz/da-store/da/blob/mem"
)

type recordingQueue struct {
	mu  sync.Mutex
	ids []ContentID
	err error
}

func (q *recordingQueue) Enqueue(_ context.Context, id ContentID, _ bool) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.err != nil {
		return q.err
	}
	q.ids = append(q.ids, id)
	return nil
}

func (q *recordingQueue) count() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.ids)
}

func contentOf(payload []byte) ContentID {
	return ContentID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}
}

func TestArchiveEntryNameRoundTrip(t *testing.T) {
	id := contentOf([]byte("payload"))
	name := ArchiveEntryName(id)
	got, ok := ParseArchiveEntryName(name)
	if !ok || got != id {
		t.Fatalf("ParseArchiveEntryName(%q) = %v, %t", name, got, ok)
	}
	for _, bad := range []string{"obj/" + name[len(ArchiveQueuePrefix):], "arcq/", "arcq/zz:1", name + "x"} {
		if _, ok := ParseArchiveEntryName(bad); ok {
			t.Fatalf("ParseArchiveEntryName(%q) accepted a malformed name", bad)
		}
	}
}

func TestPutEnqueuesEveryAcknowledgedPayload(t *testing.T) {
	ctx := context.Background()
	backend := blobmem.New()
	queue := &recordingQueue{}
	engine := testPutEngine(backend).WithArchiveQueue(queue)
	payload := []byte("archive me")

	first, err := engine.PutInline(ctx, headerFor(payload), payload)
	if err != nil || first.Code != PutCodeOK || first.Deduplicated {
		t.Fatalf("first put = %+v, %v", first, err)
	}
	// A dedupe hit enqueues again: the first put may have failed between
	// its commit and its enqueue.
	second, err := engine.PutInline(ctx, headerFor(payload), payload)
	if err != nil || second.Code != PutCodeOK || !second.Deduplicated {
		t.Fatalf("dedupe put = %+v, %v", second, err)
	}
	if got := queue.count(); got != 2 {
		t.Fatalf("enqueued %d times, want 2", got)
	}
	for _, id := range queue.ids {
		if id != contentOf(payload) {
			t.Fatalf("enqueued %v, want %v", id, contentOf(payload))
		}
	}
}

func TestPutEnqueuesAfterLosingTheCommitRace(t *testing.T) {
	ctx := context.Background()
	backend := &racingBackend{Backend: blobmem.New()}
	queue := &recordingQueue{}
	engine := testPutEngine(backend).WithArchiveQueue(queue)
	payload := []byte("raced")
	backend.raceWith = payload

	result, err := engine.PutInline(ctx, headerFor(payload), payload)
	if err != nil || result.Code != PutCodeOK || !result.Deduplicated {
		t.Fatalf("raced put = %+v, %v", result, err)
	}
	if got := queue.count(); got != 1 {
		t.Fatalf("enqueued %d times, want 1", got)
	}
}

// racingBackend stores raceWith just before the put's own Commit, so the
// put sees ErrAlreadyExists.
type racingBackend struct {
	*blobmem.Backend
	raceWith []byte
}

func (b *racingBackend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	inner, err := b.Backend.NewWriter(ctx, id)
	if err != nil {
		return nil, err
	}
	return &racingWriter{Writer: inner, backend: b, id: id}, nil
}

type racingWriter struct {
	blob.Writer
	backend *racingBackend
	id      blob.ID
}

func (w *racingWriter) Commit(ctx context.Context) error {
	winner, err := w.backend.Backend.NewWriter(ctx, w.id)
	if err != nil {
		return err
	}
	if _, err := winner.Write(w.backend.raceWith); err != nil {
		return err
	}
	if err := winner.Commit(ctx); err != nil {
		return err
	}
	return w.Writer.Commit(ctx)
}

func TestPutWithoutEnqueueIsUnavailable(t *testing.T) {
	ctx := context.Background()
	queue := &recordingQueue{err: errors.New("control store down")}
	engine := testPutEngine(blobmem.New()).WithArchiveQueue(queue)
	payload := []byte("not acknowledged")

	result, err := engine.PutInline(ctx, headerFor(payload), payload)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("put = %+v, %v; want ErrUnavailable", result, err)
	}
}

func TestPutFailuresDoNotEnqueue(t *testing.T) {
	ctx := context.Background()
	queue := &recordingQueue{}
	engine := testPutEngine(blobmem.New()).WithArchiveQueue(queue)
	payload := []byte("mismatched")
	header := headerFor([]byte("something else"))
	header.PayloadLength = uint64(len(payload))

	result, err := engine.PutInline(ctx, header, payload)
	if err != nil || result.Code != PutCodeCommitmentMismatch {
		t.Fatalf("put = %+v, %v; want a commitment mismatch", result, err)
	}
	if got := queue.count(); got != 0 {
		t.Fatalf("a failed put enqueued %d entries", got)
	}
}

func TestArchivePinSyncsBeforeWriting(t *testing.T) {
	ctx := context.Background()
	backend := blobmem.New()
	pins := newTestPinStore()
	refs := seedPinPayloads(t, backend, []byte("history-1"), []byte("history-2"))
	missing := MintRef(ContentID{Hash: [32]byte{7}, Length: 3})

	var synced [][]ContentID
	var syncErr error
	engine := NewLifecycleEngine(backend, pins).WithArchiveSync(func(_ context.Context, ids []ContentID) error {
		synced = append(synced, slices.Clone(ids))
		return syncErr
	})

	archiveKey := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: "prune-1"}
	result, err := engine.PinPayloads(ctx, archiveKey, []string{refs[0], missing, refs[1], refs[0]})
	if err != nil {
		t.Fatal(err)
	}
	if result.Results[0].Code != PinCodeOK || result.Results[1].Code != PinCodeNotFound {
		t.Fatalf("results = %+v", result.Results)
	}
	if len(synced) != 1 || len(synced[0]) != 2 {
		t.Fatalf("synced %v, want one call with the two found refs", synced)
	}

	// Other purposes never wait for the archive tier.
	for _, purpose := range []pb.PinPurpose{pb.PinPurpose_PIN_PURPOSE_SEQUENCED, pb.PinPurpose_PIN_PURPOSE_REPLAY, pb.PinPurpose_PIN_PURPOSE_AUDIT} {
		key := PinKey{HolderID: "arbiter", Purpose: purpose, ScopeKey: "1"}
		if _, err := engine.PinPayloads(ctx, key, refs); err != nil {
			t.Fatal(err)
		}
	}
	if len(synced) != 1 {
		t.Fatalf("non-ARCHIVE pins synced: %v", synced)
	}

	// A failed sync writes no pin and is UNAVAILABLE.
	syncErr = errors.New("R2 down")
	failedKey := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: "prune-2"}
	if _, err := engine.PinPayloads(ctx, failedKey, refs); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("pin with failed sync: err = %v, want ErrUnavailable", err)
	}
	if _, _, ok, _ := pins.Load(ctx, failedKey); ok {
		t.Fatal("a pin was written although its archive sync failed")
	}

	// No found refs: nothing to sync, nothing written.
	before := len(synced)
	if _, err := engine.PinPayloads(ctx, PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: "prune-3"}, []string{missing}); err != nil {
		t.Fatal(err)
	}
	if len(synced) != before {
		t.Fatal("a pin with no found refs called the archive sync")
	}
}
