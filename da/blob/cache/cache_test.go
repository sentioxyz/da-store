package cache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/mem"
)

// countingBackend counts whole-object reads that reach the inner backend
// and can hold them at a gate or corrupt them.
type countingBackend struct {
	*mem.Backend
	opens   atomic.Int32
	gate    chan struct{} // when non-nil, Open waits for it to close
	corrupt atomic.Bool
}

func newCounting() *countingBackend { return &countingBackend{Backend: mem.New()} }

func (b *countingBackend) Open(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, blob.Info, error) {
	b.opens.Add(1)
	if b.gate != nil {
		select {
		case <-b.gate:
		case <-ctx.Done():
			return nil, blob.Info{}, ctx.Err()
		}
	}
	info, err := b.Backend.Stat(ctx, id)
	if err != nil || !info.Exists {
		return nil, info, err
	}
	reader, err := b.Backend.NewRangeReader(ctx, id, offset, length)
	if err != nil {
		return nil, blob.Info{}, err
	}
	if b.corrupt.Load() {
		data, _ := io.ReadAll(reader)
		data[0] ^= 0xff
		return io.NopCloser(bytes.NewReader(data)), info, nil
	}
	return reader, info, nil
}

func idOf(data []byte) blob.ID {
	return blob.ID{Hash: sha256.Sum256(data), Length: uint64(len(data))}
}

func store(t *testing.T, backend blob.Backend, data []byte) blob.ID {
	t.Helper()
	id := idOf(data)
	w, err := backend.NewWriter(context.Background(), id)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	return id
}

func newCache(t *testing.T, inner blob.Backend, peers Peers) *Backend {
	t.Helper()
	backend, err := New(inner, Config{MaxBytes: 64, MaxObjectBytes: 32, FillTimeout: 5 * time.Second, Peers: peers, Registerer: prometheus.NewRegistry()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return backend
}

func read(t *testing.T, backend blob.Backend, id blob.ID, offset, length int64) (string, bool) {
	t.Helper()
	reader, info, err := blob.Open(context.Background(), backend, id, offset, length)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !info.Exists {
		return "", false
	}
	defer reader.Close()
	if info.Size != int64(id.Length) {
		t.Fatalf("Open size = %d, want %d", info.Size, id.Length)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return string(data), true
}

func TestLRUEvictsLeastRecentlyUsedByBytes(t *testing.T) {
	c := newLRU(10)
	a, b, d := blob.ID{Length: 1}, blob.ID{Length: 2}, blob.ID{Length: 3}
	c.add(a, make([]byte, 4))
	c.add(b, make([]byte, 4))
	c.get(a) // b is now the least recently used
	if evicted := c.add(d, make([]byte, 4)); evicted != 1 {
		t.Fatalf("evicted = %d, want 1", evicted)
	}
	if _, ok := c.get(b); ok {
		t.Fatal("least recently used entry survived")
	}
	if _, ok := c.get(a); !ok {
		t.Fatal("recently used entry was evicted")
	}
	if entries, held := c.stats(); entries != 2 || held != 8 {
		t.Fatalf("stats = %d entries, %d bytes; want 2, 8", entries, held)
	}
	c.add(blob.ID{Length: 4}, make([]byte, 11))
	if _, ok := c.get(blob.ID{Length: 4}); ok {
		t.Fatal("entry larger than the budget was stored")
	}
}

func TestWriteThroughAfterCommitOnly(t *testing.T) {
	inner := newCounting()
	cache := newCache(t, inner, nil)
	id := store(t, cache, []byte("written then read"))
	if got, _ := read(t, cache, id, 0, -1); got != "written then read" {
		t.Fatalf("read = %q", got)
	}
	if got, _ := read(t, cache, id, 8, 4); got != "then" {
		t.Fatalf("range = %q", got)
	}
	if opens := inner.opens.Load(); opens != 0 {
		t.Fatalf("inner reads = %d, want 0 after write-through", opens)
	}

	aborted := []byte("aborted upload")
	w, err := cache.NewWriter(context.Background(), idOf(aborted))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write(aborted)
	w.Abort()
	if _, ok := cache.store.get(idOf(aborted)); ok {
		t.Fatal("aborted upload was cached")
	}
}

func TestCollisionIsNotCachedFromTheLosingWriter(t *testing.T) {
	inner := newCounting()
	payload := []byte("already stored")
	store(t, inner, payload)
	cache := newCache(t, inner, nil)
	w, err := cache.NewWriter(context.Background(), idOf(payload))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write(payload)
	if err := w.Commit(context.Background()); !errors.Is(err, blob.ErrAlreadyExists) {
		t.Fatalf("Commit = %v, want ErrAlreadyExists", err)
	}
	if _, ok := cache.store.get(idOf(payload)); ok {
		t.Fatal("collision cached the losing writer's bytes")
	}
}

func TestReadFillsOnceAndNeverCachesAbsence(t *testing.T) {
	inner := newCounting()
	cache := newCache(t, inner, nil)
	payload := []byte("filled on first read")
	id := idOf(payload)

	if _, found := read(t, cache, id, 0, -1); found {
		t.Fatal("missing object reported as found")
	}
	store(t, inner, payload) // written behind the cache's back
	if got, found := read(t, cache, id, 0, -1); !found || got != string(payload) {
		t.Fatalf("read after write = %q, %v; absence must not be cached", got, found)
	}
	if got, _ := read(t, cache, id, 7, -1); got != "on first read" {
		t.Fatalf("range = %q", got)
	}
	if opens := inner.opens.Load(); opens != 2 {
		t.Fatalf("inner reads = %d, want 2 (one miss, one fill)", opens)
	}
	if info, err := cache.Stat(context.Background(), id); err != nil || !info.Exists || info.Size != int64(len(payload)) {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
}

func TestLargeObjectsBypass(t *testing.T) {
	inner := newCounting()
	cache := newCache(t, inner, nil)
	payload := bytes.Repeat([]byte("x"), 40) // above MaxObjectBytes
	id := store(t, cache, payload)
	for range 2 {
		if got, _ := read(t, cache, id, 30, 5); got != "xxxxx" {
			t.Fatalf("range = %q", got)
		}
	}
	if opens := inner.opens.Load(); opens != 2 {
		t.Fatalf("inner reads = %d, want 2 (uncached)", opens)
	}
}

func TestConcurrentMissesShareOneFill(t *testing.T) {
	inner := newCounting()
	payload := []byte("one fill for all")
	id := store(t, inner, payload)
	inner.gate = make(chan struct{})
	cache := newCache(t, inner, nil)

	const readers = 8
	var wg sync.WaitGroup
	results := make(chan string, readers)
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reader, _, err := cache.Open(context.Background(), id, 0, -1)
			if err != nil {
				results <- "error: " + err.Error()
				return
			}
			data, _ := io.ReadAll(reader)
			results <- string(data)
		}()
	}
	waitFor(t, func() bool { return inner.opens.Load() == 1 })
	time.Sleep(20 * time.Millisecond) // let the other readers join the flight
	close(inner.gate)
	wg.Wait()
	close(results)
	for got := range results {
		if got != string(payload) {
			t.Fatalf("reader got %q", got)
		}
	}
	if opens := inner.opens.Load(); opens != 1 {
		t.Fatalf("inner reads = %d, want 1", opens)
	}
}

func TestCancelledCallerDoesNotAbortSharedFill(t *testing.T) {
	inner := newCounting()
	payload := []byte("survives a cancel")
	id := store(t, inner, payload)
	inner.gate = make(chan struct{})
	cache := newCache(t, inner, nil)

	ctx, cancel := context.WithCancel(context.Background())
	firstErr := make(chan error, 1)
	go func() {
		_, _, err := cache.Open(ctx, id, 0, -1)
		firstErr <- err
	}()
	waitFor(t, func() bool { return inner.opens.Load() == 1 })
	cancel()
	if err := <-firstErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled caller = %v, want context.Canceled", err)
	}
	close(inner.gate)
	waitFor(t, func() bool { _, ok := cache.store.get(id); return ok })
	if got, _ := read(t, cache, id, 0, -1); got != string(payload) {
		t.Fatalf("read = %q", got)
	}
	if opens := inner.opens.Load(); opens != 1 {
		t.Fatalf("inner reads = %d, want 1", opens)
	}
}

func TestCorruptBackendBytesAreNotCached(t *testing.T) {
	inner := newCounting()
	id := store(t, inner, []byte("bit rot"))
	inner.corrupt.Store(true)
	cache := newCache(t, inner, nil)
	if _, _, err := cache.Open(context.Background(), id, 0, -1); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("Open = %v, want ErrDigestMismatch", err)
	}
	if _, ok := cache.store.get(id); ok {
		t.Fatal("corrupt bytes were cached")
	}
}

// fakePeers owns every object on "owner" unless self is set.
type fakePeers struct {
	self   bool
	stall  bool // Get blocks until its context ends
	mu     sync.Mutex
	gets   int
	get    func(blob.ID) ([]byte, bool, error)
	pushed map[blob.ID][]byte
}

func (p *fakePeers) Owner(blob.ID) (string, bool) { return "owner", p.self }

func (p *fakePeers) Get(ctx context.Context, owner string, id blob.ID) ([]byte, bool, error) {
	p.mu.Lock()
	p.gets++
	p.mu.Unlock()
	if owner != "owner" {
		panic("wrong owner")
	}
	if p.stall {
		<-ctx.Done()
		return nil, false, ctx.Err()
	}
	return p.get(id)
}

func (p *fakePeers) Push(_ string, id blob.ID, data []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pushed == nil {
		p.pushed = map[blob.ID][]byte{}
	}
	p.pushed[id] = data
}

func TestNonOwnerReadsFromOwnerAndKeepsNoCopy(t *testing.T) {
	inner := newCounting()
	payload := []byte("owned elsewhere")
	id := store(t, inner, payload)
	peers := &fakePeers{get: func(blob.ID) ([]byte, bool, error) { return payload, true, nil }}
	cache := newCache(t, inner, peers)
	for range 2 {
		if got, _ := read(t, cache, id, 6, 9); got != "elsewhere" {
			t.Fatalf("range = %q", got)
		}
	}
	if peers.gets != 2 || inner.opens.Load() != 0 {
		t.Fatalf("peer gets = %d, inner reads = %d; want 2 and 0", peers.gets, inner.opens.Load())
	}
	if _, ok := cache.store.get(id); ok {
		t.Fatal("non-owner kept a copy")
	}
}

func TestNonOwnerFallsBackToBackend(t *testing.T) {
	payload := []byte("owner is down")
	for name, get := range map[string]func(blob.ID) ([]byte, bool, error){
		"error":      func(blob.ID) ([]byte, bool, error) { return nil, false, errors.New("connection refused") },
		"bad digest": func(blob.ID) ([]byte, bool, error) { return []byte("owner is dowN"), true, nil },
	} {
		t.Run(name, func(t *testing.T) {
			inner := newCounting()
			id := store(t, inner, payload)
			cache := newCache(t, inner, &fakePeers{get: get})
			if got, _ := read(t, cache, id, 0, -1); got != string(payload) {
				t.Fatalf("read = %q", got)
			}
			if inner.opens.Load() != 1 {
				t.Fatalf("inner reads = %d, want 1", inner.opens.Load())
			}
			if _, ok := cache.store.get(id); !ok {
				t.Fatal("fallback fill was not cached")
			}
		})
	}
}

func TestNonOwnerTrustsOwnerNotFound(t *testing.T) {
	inner := newCounting()
	cache := newCache(t, inner, &fakePeers{get: func(blob.ID) ([]byte, bool, error) { return nil, false, nil }})
	if _, found := read(t, cache, idOf([]byte("nowhere")), 0, -1); found {
		t.Fatal("found an object the owner does not have")
	}
	if inner.opens.Load() != 0 {
		t.Fatalf("inner reads = %d, want 0", inner.opens.Load())
	}
}

func TestNonOwnerWritePushesToOwner(t *testing.T) {
	peers := &fakePeers{}
	cache := newCache(t, newCounting(), peers)
	payload := []byte("pushed to owner")
	id := store(t, cache, payload)
	if !bytes.Equal(peers.pushed[id], payload) {
		t.Fatalf("pushed = %q", peers.pushed[id])
	}
	if _, ok := cache.store.get(id); ok {
		t.Fatal("non-owner kept the written copy")
	}
}

func TestOwnerSideNeverForwards(t *testing.T) {
	inner := newCounting()
	payload := []byte("owner side")
	id := store(t, inner, payload)
	peers := &fakePeers{get: func(blob.ID) ([]byte, bool, error) { panic("LoadLocal consulted a peer") }}
	cache := newCache(t, inner, peers)
	data, found, err := cache.LoadLocal(context.Background(), id)
	if err != nil || !found || string(data) != string(payload) {
		t.Fatalf("LoadLocal = %q, %v, %v", data, found, err)
	}
	if _, _, err := cache.LoadLocal(context.Background(), idOf(bytes.Repeat([]byte("y"), 40))); !errors.Is(err, ErrNotCacheable) {
		t.Fatalf("LoadLocal(large) = %v, want ErrNotCacheable", err)
	}
	ctx := context.Background()
	if err := cache.Accept(ctx, idOf([]byte("pushed")), []byte("pusheD")); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("Accept(bad) = %v, want ErrDigestMismatch", err)
	}
	// Bytes for an object the store does not hold would let Stat, and so
	// put dedupe and pinning, get ahead of the store.
	if err := cache.Accept(ctx, idOf([]byte("pushed")), []byte("pushed")); !errors.Is(err, ErrNotStored) {
		t.Fatalf("Accept(unstored) = %v, want ErrNotStored", err)
	}
	if info, _ := cache.Stat(ctx, idOf([]byte("pushed"))); info.Exists {
		t.Fatal("refused push made Stat report the object")
	}
	store(t, inner, []byte("pushed"))
	if err := cache.Accept(ctx, idOf([]byte("pushed")), []byte("pushed")); err != nil {
		t.Fatalf("Accept = %v", err)
	}
	if _, ok := cache.store.get(idOf([]byte("pushed"))); !ok {
		t.Fatal("accepted bytes were not stored")
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFillBudgetBypassesInsteadOfBuffering(t *testing.T) {
	inner := newCounting()
	first := store(t, inner, bytes.Repeat([]byte("a"), 20))
	second := store(t, inner, bytes.Repeat([]byte("b"), 20))
	inner.gate = make(chan struct{})
	cache, err := New(inner, Config{MaxBytes: 64, MaxObjectBytes: 32, MaxFillBytes: 32, FillTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	go func() {
		reader, _, err := cache.Open(context.Background(), first, 0, -1)
		if err == nil {
			reader.Close()
		}
		firstDone <- err
	}()
	waitFor(t, func() bool { return inner.opens.Load() == 1 }) // first holds 20 of 32 bytes
	if _, ok := cache.Reserve(20); ok {
		t.Fatal("budget granted beyond MaxFillBytes")
	}
	secondDone := make(chan error, 1)
	go func() {
		reader, _, err := cache.Open(context.Background(), second, 0, -1)
		if err == nil {
			data, _ := io.ReadAll(reader)
			reader.Close()
			if !bytes.Equal(data, bytes.Repeat([]byte("b"), 20)) {
				err = fmt.Errorf("bypass read %q", data)
			}
		}
		secondDone <- err
	}()
	waitFor(t, func() bool { return inner.opens.Load() == 2 }) // second streams uncached
	close(inner.gate)
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	if err := <-secondDone; err != nil {
		t.Fatal(err)
	}
	if _, ok := cache.store.get(second); ok {
		t.Fatal("busy read was cached")
	}
	if _, ok := cache.store.get(first); !ok {
		t.Fatal("fill within budget was not cached")
	}
	if release, ok := cache.Reserve(32); !ok {
		t.Fatal("budget not returned after the fills")
	} else {
		release()
	}
}

// absentFirst answers "not found" to its first Open, after a gate, and
// serves normally afterwards: the object is committed while that lookup is
// in flight.
type absentFirst struct {
	*mem.Backend
	gate  chan struct{}
	calls atomic.Int32
}

func (b *absentFirst) Open(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, blob.Info, error) {
	if b.calls.Add(1) == 1 {
		<-b.gate
		return nil, blob.Info{}, nil
	}
	return blob.Open(ctx, b.Backend, id, offset, length)
}

func TestSharedAbsenceIsRecheckedByLaterCallers(t *testing.T) {
	inner := &absentFirst{Backend: mem.New(), gate: make(chan struct{})}
	cache := newCache(t, inner, nil)
	payload := []byte("committed mid-flight")
	id := idOf(payload)

	results := make(chan bool, 2)
	open := func() {
		reader, info, err := cache.Open(context.Background(), id, 0, -1)
		if reader != nil {
			reader.Close()
		}
		results <- err == nil && info.Exists
	}
	go open()
	waitFor(t, func() bool { return inner.calls.Load() == 1 })
	store(t, inner.Backend, payload) // the Put is acknowledged here
	go open()                        // a fetch that starts after the ack
	time.Sleep(20 * time.Millisecond)
	close(inner.gate)
	<-results // the first caller may legitimately see either answer
	if found := <-results; !found {
		t.Fatal("a fetch after the acknowledged Put got the stale absence")
	}
}

func TestStalledOwnerLeavesTimeForBackendFallback(t *testing.T) {
	inner := newCounting()
	id := store(t, inner, []byte("stalled owner"))
	const fillTimeout = 400 * time.Millisecond
	cache, err := New(inner, Config{MaxBytes: 64, MaxObjectBytes: 32, FillTimeout: fillTimeout, Peers: &fakePeers{stall: true}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), fillTimeout) // the fetch stall guard
	defer cancel()
	started := time.Now()
	reader, info, err := cache.Open(ctx, id, 0, -1)
	if err != nil {
		t.Fatalf("Open after a stalled owner = %v, want the backend fallback", err)
	}
	data, _ := io.ReadAll(reader)
	reader.Close()
	if !info.Exists || string(data) != "stalled owner" {
		t.Fatalf("Open = %+v %q", info, data)
	}
	if elapsed := time.Since(started); elapsed >= fillTimeout*3/4 {
		t.Fatalf("fallback took %s, the owner request was not bounded", elapsed)
	}
	for _, peerTimeout := range []time.Duration{-time.Second, fillTimeout, 2 * fillTimeout} {
		if _, err := New(inner, Config{MaxBytes: 64, MaxObjectBytes: 32, FillTimeout: fillTimeout, PeerTimeout: peerTimeout}); err == nil {
			t.Errorf("New accepted peer timeout %s with fill timeout %s", peerTimeout, fillTimeout)
		}
	}
}

func TestWriteThroughBuffersHoldTheFillBudget(t *testing.T) {
	cache, err := New(mem.New(), Config{MaxBytes: 64, MaxObjectBytes: 32, MaxFillBytes: 32, FillTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	first, second, third := bytes.Repeat([]byte("a"), 20), bytes.Repeat([]byte("b"), 20), bytes.Repeat([]byte("c"), 20)
	open := func(data []byte) blob.Writer {
		w, err := cache.NewWriter(context.Background(), idOf(data))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		return w
	}
	firstWriter := open(first) // holds 20 of 32 bytes until Commit
	if _, ok := cache.Reserve(20); ok {
		t.Fatal("an upload buffer did not hold the fill budget")
	}
	secondWriter := open(second) // budget exhausted: no write-through
	if err := secondWriter.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := firstWriter.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := cache.store.get(idOf(first)); !ok {
		t.Fatal("upload within budget was not cached")
	}
	if _, ok := cache.store.get(idOf(second)); ok {
		t.Fatal("upload beyond the budget was buffered")
	}
	open(third).Abort()
	release, ok := cache.Reserve(32)
	if !ok {
		t.Fatal("budget not returned after Commit and Abort")
	}
	release()
}
