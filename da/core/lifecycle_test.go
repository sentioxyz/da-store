package core

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob"
	blobmem "github.com/sentioxyz/da-store/da/blob/mem"
)

func TestLifecycleSuccessfulRefsAndEpochStateMachine(t *testing.T) {
	ctx := context.Background()
	backend := blobmem.New()
	pins := newTestPinStore()
	engine := NewLifecycleEngine(backend, pins)
	key := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "8"}
	refs := seedPinPayloads(t, backend, []byte("one"), []byte("two"), []byte("three"))
	missing := MintRef(ContentID{Hash: [32]byte{9}, Length: 1})

	result, err := engine.PinPayloads(ctx, key, []string{refs[0], missing, refs[1], refs[0]})
	if err != nil {
		t.Fatal(err)
	}
	if result.Results[0].Code != PinCodeOK || result.Results[1].Code != PinCodeNotFound ||
		result.Results[2].Code != PinCodeOK || result.Results[3].Code != PinCodeOK {
		t.Fatalf("pin results = %+v", result.Results)
	}
	record, version, ok, err := pins.Load(ctx, key)
	if err != nil || !ok || record.Epoch != 1 || record.State != "active" ||
		!slices.Equal(record.Refs, []string{refs[0], refs[1]}) {
		t.Fatalf("first record = %+v version=%q ok=%t err=%v", record, version, ok, err)
	}
	if slices.Contains(record.Refs, missing) {
		t.Fatal("NOT_FOUND ref was written to pin")
	}

	if _, err := engine.PinPayloads(ctx, key, []string{refs[1], refs[2]}); err != nil {
		t.Fatal(err)
	}
	record, version, _, _ = pins.Load(ctx, key)
	if record.Epoch != 1 || !slices.Equal(record.Refs, refs) {
		t.Fatalf("union record = %+v", record)
	}
	if err := engine.ReleasePins(ctx, key); err != nil {
		t.Fatal(err)
	}
	released, releasedVersion, _, _ := pins.Load(ctx, key)
	if released.State != "released" || released.Epoch != 1 || releasedVersion == version {
		t.Fatalf("released record = %+v version=%q", released, releasedVersion)
	}
	if err := engine.ReleasePins(ctx, key); err != nil {
		t.Fatalf("idempotent release: %v", err)
	}
	if _, err := engine.PinPayloads(ctx, key, []string{refs[2]}); err != nil {
		t.Fatal(err)
	}
	rebuilt, _, _, _ := pins.Load(ctx, key)
	if rebuilt.State != "active" || rebuilt.Epoch != 2 || !slices.Equal(rebuilt.Refs, []string{refs[2]}) {
		t.Fatalf("rebuilt record = %+v", rebuilt)
	}
}

func TestLifecycleConcurrentUnionHasNoLostUpdates(t *testing.T) {
	ctx := context.Background()
	backend := blobmem.New()
	pins := newTestPinStore()
	refs := seedPinPayloads(t, backend, []byte("left"), []byte("right"))
	key := PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_AUDIT, ScopeKey: "10"}
	engines := []*LifecycleEngine{NewLifecycleEngine(backend, pins), NewLifecycleEngine(backend, pins)}
	start := make(chan struct{})
	errCh := make(chan error, 2)
	var wait sync.WaitGroup
	for index := range engines {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			<-start
			_, err := engines[index].PinPayloads(ctx, key, []string{refs[index]})
			errCh <- err
		}(index)
	}
	close(start)
	wait.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	record, _, _, _ := pins.Load(ctx, key)
	if !slices.Equal(record.Refs, refs) {
		t.Fatalf("concurrent union refs = %v, want %v", record.Refs, refs)
	}
}

func TestLifecycleCASRetryLimit(t *testing.T) {
	backend := blobmem.New()
	ref := seedPinPayloads(t, backend, []byte("payload"))[0]
	pins := &conflictingPinStore{}
	engine := NewLifecycleEngine(backend, pins)
	engine.backoff = func(context.Context, int) error { return nil }
	_, err := engine.PinPayloads(context.Background(), PinKey{
		HolderID: "h", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: "s",
	}, []string{ref})
	if !errors.Is(err, ErrUnavailable) || pins.creates != pinCASRetries+1 {
		t.Fatalf("error = %v, creates = %d, want unavailable after initial attempt plus %d retries", err, pins.creates, pinCASRetries)
	}
}

func TestLifecycleSucceedsAfterEightCASRetries(t *testing.T) {
	backend := blobmem.New()
	ref := seedPinPayloads(t, backend, []byte("eventual CAS success"))[0]
	pins := &retryingPinStore{remaining: pinCASRetries, inner: newTestPinStore()}
	engine := NewLifecycleEngine(backend, pins)
	engine.backoff = func(context.Context, int) error { return nil }
	result, err := engine.PinPayloads(context.Background(), PinKey{
		HolderID: "h", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: "eventual",
	}, []string{ref})
	if err != nil || result.Results[0].Code != PinCodeOK || pins.creates != pinCASRetries+1 {
		t.Fatalf("result = %+v, error = %v, creates = %d", result, err, pins.creates)
	}
}

func seedPinPayloads(t *testing.T, backend blob.Backend, payloads ...[]byte) []string {
	t.Helper()
	put := testPutEngine(backend)
	refs := make([]string, len(payloads))
	for index, payload := range payloads {
		result, err := put.PutInline(context.Background(), headerFor(payload), payload)
		if err != nil || result.Code != PutCodeOK {
			t.Fatalf("seed %d = %+v, %v", index, result, err)
		}
		refs[index] = result.PayloadRef
	}
	slices.Sort(refs)
	return refs
}

type conflictingPinStore struct {
	creates int
}

type retryingPinStore struct {
	remaining int
	creates   int
	inner     *testPinStore
}

func (s *retryingPinStore) Load(ctx context.Context, key PinKey) (PinRecord, string, bool, error) {
	return s.inner.Load(ctx, key)
}

func (s *retryingPinStore) Create(ctx context.Context, key PinKey, record PinRecord) (string, error) {
	s.creates++
	if s.remaining > 0 {
		s.remaining--
		return "", ErrCASConflict
	}
	return s.inner.Create(ctx, key, record)
}

func (s *retryingPinStore) Replace(ctx context.Context, key PinKey, record PinRecord, version string) (string, error) {
	return s.inner.Replace(ctx, key, record, version)
}

func (*conflictingPinStore) Load(context.Context, PinKey) (PinRecord, string, bool, error) {
	return PinRecord{}, "", false, nil
}

func (s *conflictingPinStore) Create(context.Context, PinKey, PinRecord) (string, error) {
	s.creates++
	return "", ErrCASConflict
}

func (*conflictingPinStore) Replace(context.Context, PinKey, PinRecord, string) (string, error) {
	return "", ErrCASConflict
}

type testPinEntry struct {
	record  PinRecord
	version string
}

type testPinStore struct {
	mu      sync.Mutex
	records map[string]testPinEntry
	counter int64
}

func newTestPinStore() *testPinStore {
	return &testPinStore{records: make(map[string]testPinEntry)}
}

func (s *testPinStore) Load(_ context.Context, key PinKey) (PinRecord, string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.records[key.Encode()]
	entry.record.Refs = append([]string(nil), entry.record.Refs...)
	return entry.record, entry.version, ok, nil
}

func (s *testPinStore) Create(_ context.Context, key PinKey, record PinRecord) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := key.Encode()
	if _, ok := s.records[name]; ok {
		return "", ErrCASConflict
	}
	return s.storeLocked(name, record), nil
}

func (s *testPinStore) Replace(_ context.Context, key PinKey, record PinRecord, version string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := key.Encode()
	entry, ok := s.records[name]
	if !ok || version == "" || entry.version != version {
		return "", ErrCASConflict
	}
	return s.storeLocked(name, record), nil
}

func (s *testPinStore) storeLocked(name string, record PinRecord) string {
	s.counter++
	version := strconv.FormatInt(s.counter, 10)
	record.Refs = append([]string(nil), record.Refs...)
	s.records[name] = testPinEntry{record: record, version: version}
	return version
}
