// Package cache is a read cache for immutable payload objects: a blob.Backend
// decorator that keeps whole objects in a byte-bounded in-memory LRU, filled
// on write (after a successful Commit) and on the first read.
//
// Payload objects are content addressed and never change, so an entry can
// never be stale and replicas need no coordination for correctness. An entry
// is created only from bytes whose SHA-256 and length match the blob.ID, and
// only once the object is known to exist in the store; absence is never
// cached, because a missing object may be written a moment later.
//
// With Peers configured, every object has one owner replica. Writes are
// handed to the owner, and a replica that misses asks the owner, which fills
// from the object store at most once for the whole cluster (package peer).
//
// Design: internal design doc "DA read cache" (2026-11-09).
package cache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/blob"
	"golang.org/x/sync/singleflight"
)

// ErrNotCacheable reports an object larger than Config.MaxObjectBytes.
var ErrNotCacheable = errors.New("cache: object is not cacheable")

// ErrDigestMismatch reports bytes whose SHA-256 or length differ from the ID.
var ErrDigestMismatch = errors.New("cache: bytes do not match the object id")

// ErrNotStored reports pushed bytes for an object the store does not hold.
var ErrNotStored = errors.New("cache: object is not in the store")

// ErrBusy reports that the in-flight fill budget is exhausted. Open then
// reads straight from the inner backend; the peer protocol answers 503.
var ErrBusy = errors.New("cache: fill budget exhausted")

// Peers routes objects to their owner replica. A nil Peers makes this
// replica the owner of every object.
type Peers interface {
	// Owner returns the address of the replica that owns id, and whether
	// that replica is this one.
	Owner(id blob.ID) (addr string, self bool)
	// Get asks owner for the whole object. found=false with a nil error
	// means the owner's store does not have it. The caller verifies data.
	Get(ctx context.Context, owner string, id blob.ID) (data []byte, found bool, err error)
	// Push hands verified bytes to owner, best effort and without blocking.
	Push(owner string, id blob.ID, data []byte)
}

// Config sizes the cache.
type Config struct {
	// MaxBytes bounds the bytes held in memory; must be positive.
	MaxBytes int64
	// MaxObjectBytes is the largest object cached; larger objects bypass
	// the cache. Must be positive and at most MaxBytes.
	MaxObjectBytes int64
	// FillTimeout bounds one fill (an owner request or a whole-object read
	// from the inner backend). Fills run detached from the requesting
	// caller so that one caller's cancellation does not fail the others.
	FillTimeout time.Duration
	// PeerTimeout bounds one owner request inside a fill, so that a stalled
	// owner leaves the rest of FillTimeout for the fallback read from the
	// inner backend. Zero means FillTimeout/4; must be below FillTimeout.
	PeerTimeout time.Duration
	// MaxFillBytes bounds the bytes buffered at once for fills, peer
	// transfers and write-through uploads, on top of MaxBytes. Zero means
	// max(MaxObjectBytes, MaxBytes/4).
	MaxFillBytes int64
	// Peers is optional; see Peers.
	Peers Peers
	// Registerer receives the cache metrics; nil leaves them unregistered.
	Registerer prometheus.Registerer
}

// Backend is the cache decorator.
type Backend struct {
	inner          blob.Backend
	store          *lru
	maxObjectBytes int64
	fillTimeout    time.Duration
	peerTimeout    time.Duration
	peers          Peers
	flights        singleflight.Group
	metrics        metrics

	fillMu     sync.Mutex
	fillBudget int64
	fillInUse  int64
}

// New wraps inner.
func New(inner blob.Backend, config Config) (*Backend, error) {
	if inner == nil {
		return nil, errors.New("cache: nil inner backend")
	}
	if config.MaxBytes <= 0 || config.MaxObjectBytes <= 0 || config.MaxObjectBytes > config.MaxBytes {
		return nil, fmt.Errorf("cache: need 0 < max object bytes (%d) <= max bytes (%d)", config.MaxObjectBytes, config.MaxBytes)
	}
	if config.FillTimeout <= 0 {
		return nil, errors.New("cache: fill timeout must be positive")
	}
	peerTimeout := config.PeerTimeout
	if peerTimeout == 0 {
		peerTimeout = config.FillTimeout / 4
	}
	if peerTimeout <= 0 || peerTimeout >= config.FillTimeout {
		return nil, fmt.Errorf("cache: peer timeout (%s) must be positive and below the fill timeout (%s)", peerTimeout, config.FillTimeout)
	}
	fillBudget := config.MaxFillBytes
	if fillBudget == 0 {
		fillBudget = max(config.MaxObjectBytes, config.MaxBytes/4)
	}
	if fillBudget < config.MaxObjectBytes {
		return nil, fmt.Errorf("cache: max fill bytes (%d) is below max object bytes (%d)", fillBudget, config.MaxObjectBytes)
	}
	backend := &Backend{
		inner:          inner,
		store:          newLRU(config.MaxBytes),
		maxObjectBytes: config.MaxObjectBytes,
		fillTimeout:    config.FillTimeout,
		peerTimeout:    peerTimeout,
		peers:          config.Peers,
		fillBudget:     fillBudget,
	}
	var err error
	backend.metrics, err = newMetrics(config.Registerer, backend.store)
	if err != nil {
		return nil, err
	}
	return backend, nil
}

// Cacheable reports whether id is small enough to be cached.
func (b *Backend) Cacheable(id blob.ID) bool {
	return id.Length <= uint64(b.maxObjectBytes)
}

// Reserve takes n bytes of the in-flight fill budget without waiting. The
// peer protocol reserves a pushed body before reading it.
func (b *Backend) Reserve(n int64) (release func(), ok bool) {
	b.fillMu.Lock()
	defer b.fillMu.Unlock()
	if b.fillInUse+n > b.fillBudget {
		return nil, false
	}
	b.fillInUse += n
	var once sync.Once
	return func() {
		once.Do(func() {
			b.fillMu.Lock()
			b.fillInUse -= n
			b.fillMu.Unlock()
		})
	}, true
}

func (b *Backend) owner(id blob.ID) (string, bool) {
	if b.peers == nil {
		return "", true
	}
	return b.peers.Owner(id)
}

func (b *Backend) insert(id blob.ID, data []byte) {
	if evicted := b.store.add(id, data); evicted > 0 {
		b.metrics.evictions.Add(float64(evicted))
	}
}

func verify(id blob.ID, data []byte) error {
	if uint64(len(data)) != id.Length || sha256.Sum256(data) != id.Hash {
		return ErrDigestMismatch
	}
	return nil
}

// NewWriter tees a cacheable upload into memory; the bytes reach the cache
// (or the owner) only after the inner Commit succeeds. The buffer holds a
// reservation of the fill budget until Commit or Abort; when the budget is
// exhausted the upload proceeds without write-through.
func (b *Backend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	inner, err := b.inner.NewWriter(ctx, id)
	if err != nil {
		return nil, err
	}
	w := &writer{Writer: inner, backend: b, id: id}
	if b.Cacheable(id) {
		if release, ok := b.Reserve(int64(id.Length)); ok {
			w.tee, w.release = true, release
			w.buffer = make([]byte, 0, int(id.Length))
		} else {
			b.metrics.writeThrough.WithLabelValues("busy").Inc()
		}
	}
	return w, nil
}

func (b *Backend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	if data, ok := b.store.get(id); ok {
		return blob.Info{Exists: true, Size: int64(len(data))}, nil
	}
	return b.inner.Stat(ctx, id)
}

func (b *Backend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	if data, ok := b.store.get(id); ok {
		return sliceReader(data, offset, length)
	}
	return b.inner.NewRangeReader(ctx, id, offset, length)
}

// Open serves a hit from memory, fills a cacheable miss (from the owner or
// the inner backend), and passes an uncacheable object straight through.
func (b *Backend) Open(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, blob.Info, error) {
	if data, ok := b.store.get(id); ok {
		b.metrics.lookups.WithLabelValues("hit").Inc()
		return openSlice(data, offset, length)
	}
	if !b.Cacheable(id) {
		b.metrics.lookups.WithLabelValues("bypass").Inc()
		return blob.Open(ctx, b.inner, id, offset, length)
	}
	data, found, err := b.fill(ctx, id)
	if errors.Is(err, ErrBusy) {
		// Too many fills in flight: stream from the store uncached rather
		// than buffer another whole object.
		b.metrics.lookups.WithLabelValues("busy").Inc()
		return blob.Open(ctx, b.inner, id, offset, length)
	}
	b.metrics.lookups.WithLabelValues("miss").Inc()
	if err != nil || !found {
		return nil, blob.Info{}, err
	}
	return openSlice(data, offset, length)
}

// LoadLocal returns the whole object from this replica's cache or, on a
// miss, from the inner backend (inserting it). It never consults peers: it
// serves the owner side of the peer protocol, which must not forward.
func (b *Backend) LoadLocal(ctx context.Context, id blob.ID) ([]byte, bool, error) {
	if !b.Cacheable(id) {
		return nil, false, ErrNotCacheable
	}
	if data, ok := b.store.get(id); ok {
		return data, true, nil
	}
	return b.fillFromBackend(ctx, id)
}

// Accept stores bytes pushed by a peer after verifying them and confirming
// that the store holds the object: a cached entry answers Stat, which
// decides put dedupe and pinning, so it must never get ahead of the store.
func (b *Backend) Accept(ctx context.Context, id blob.ID, data []byte) error {
	if !b.Cacheable(id) {
		return ErrNotCacheable
	}
	if err := verify(id, data); err != nil {
		return err
	}
	info, err := b.inner.Stat(ctx, id)
	if err != nil {
		return fmt.Errorf("cache: confirm pushed object: %w", err)
	}
	if !info.Exists || info.Size < 0 || uint64(info.Size) != id.Length {
		return ErrNotStored
	}
	b.insert(id, data)
	return nil
}

type fillResult struct {
	data  []byte
	found bool
}

// flight runs fn once per key across concurrent callers, on a context that
// the callers' cancellation does not reach. Each caller stops waiting when
// its own context ends; the fill still completes for the others.
//
// A shared "not found" may predate the caller: a flight that began before
// a Commit can answer a fetch that began after the Put was acknowledged.
// Callers that shared an absence therefore look once more on their own.
func (b *Backend) flight(ctx context.Context, key string, fn func(context.Context) (fillResult, error)) ([]byte, bool, error) {
	run := func() (fillResult, error) {
		fillCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), b.fillTimeout)
		defer cancel()
		return fn(fillCtx)
	}
	results := b.flights.DoChan(key, func() (any, error) { return run() })
	select {
	case result := <-results:
		if result.Err != nil {
			return nil, false, result.Err
		}
		filled := result.Val.(fillResult)
		if !filled.found && result.Shared {
			filled, err := run()
			return filled.data, filled.found, err
		}
		return filled.data, filled.found, nil
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

func (b *Backend) fill(ctx context.Context, id blob.ID) ([]byte, bool, error) {
	owner, self := b.owner(id)
	if self {
		return b.fillFromBackend(ctx, id)
	}
	return b.flight(ctx, "peer/"+id.String(), func(fillCtx context.Context) (fillResult, error) {
		release, ok := b.Reserve(int64(id.Length))
		if !ok {
			b.metrics.fills.WithLabelValues("peer", "busy").Inc()
			return fillResult{}, ErrBusy
		}
		// A stalled owner must not use up the whole fill: the fallback
		// below needs the rest of fillCtx.
		peerCtx, cancel := context.WithTimeout(fillCtx, b.peerTimeout)
		data, found, err := b.peers.Get(peerCtx, owner, id)
		cancel()
		release()
		if err == nil && found {
			err = verify(id, data)
		}
		switch {
		case err == nil && found:
			// The owner keeps the one copy; this replica does not insert.
			b.metrics.fills.WithLabelValues("peer", "ok").Inc()
			return fillResult{data: data, found: true}, nil
		case err == nil:
			// The owner just asked the same store.
			b.metrics.fills.WithLabelValues("peer", "not_found").Inc()
			return fillResult{}, nil
		default:
			b.metrics.fills.WithLabelValues("peer", "error").Inc()
			data, found, err := b.fillFromBackend(fillCtx, id)
			return fillResult{data: data, found: found}, err
		}
	})
}

func (b *Backend) fillFromBackend(ctx context.Context, id blob.ID) ([]byte, bool, error) {
	return b.flight(ctx, "backend/"+id.String(), func(fillCtx context.Context) (fillResult, error) {
		if data, ok := b.store.get(id); ok {
			return fillResult{data: data, found: true}, nil
		}
		release, ok := b.Reserve(int64(id.Length))
		if !ok {
			b.metrics.fills.WithLabelValues("backend", "busy").Inc()
			return fillResult{}, ErrBusy
		}
		defer release()
		data, found, err := b.readWhole(fillCtx, id)
		switch {
		case err != nil:
			b.metrics.fills.WithLabelValues("backend", "error").Inc()
			return fillResult{}, err
		case !found:
			b.metrics.fills.WithLabelValues("backend", "not_found").Inc()
			return fillResult{}, nil
		}
		b.metrics.fills.WithLabelValues("backend", "ok").Inc()
		b.insert(id, data)
		return fillResult{data: data, found: true}, nil
	})
}

func (b *Backend) readWhole(ctx context.Context, id blob.ID) ([]byte, bool, error) {
	reader, info, err := blob.Open(ctx, b.inner, id, 0, -1)
	if err != nil {
		return nil, false, err
	}
	if !info.Exists {
		return nil, false, nil
	}
	defer reader.Close()
	if info.Size < 0 || uint64(info.Size) != id.Length {
		return nil, false, fmt.Errorf("cache: stored object has size %d, want %d", info.Size, id.Length)
	}
	data := make([]byte, int(id.Length))
	if _, err := io.ReadFull(reader, data); err != nil {
		return nil, false, fmt.Errorf("cache: read object: %w", err)
	}
	if err := verify(id, data); err != nil {
		return nil, false, fmt.Errorf("cache: stored object: %w", err)
	}
	return data, true, nil
}

func (b *Backend) writeThrough(id blob.ID, data []byte) {
	if verify(id, data) != nil {
		return
	}
	owner, self := b.owner(id)
	if self {
		b.metrics.writeThrough.WithLabelValues("local").Inc()
		b.insert(id, data)
		return
	}
	b.metrics.writeThrough.WithLabelValues("peer").Inc()
	b.peers.Push(owner, id, data)
}

type writer struct {
	blob.Writer
	backend *Backend
	id      blob.ID
	tee     bool
	buffer  []byte
	release func() // returns the buffer's fill-budget reservation
}

func (w *writer) Write(data []byte) (int, error) {
	n, err := w.Writer.Write(data)
	if w.tee {
		if uint64(len(w.buffer)+n) > w.id.Length {
			w.stopTee()
		} else {
			w.buffer = append(w.buffer, data[:n]...)
		}
	}
	return n, err
}

func (w *writer) Commit(ctx context.Context) error {
	err := w.Writer.Commit(ctx)
	if err == nil && w.tee {
		// Once inserted the bytes count against MaxBytes, and once queued
		// for a push against the push queue's own bound.
		w.backend.writeThrough(w.id, w.buffer)
	}
	w.stopTee()
	return err
}

func (w *writer) Abort() {
	w.Writer.Abort()
	w.stopTee()
}

func (w *writer) stopTee() {
	w.tee, w.buffer = false, nil
	if w.release != nil {
		w.release()
		w.release = nil
	}
}

func openSlice(data []byte, offset, length int64) (io.ReadCloser, blob.Info, error) {
	reader, err := sliceReader(data, offset, length)
	if err != nil {
		return nil, blob.Info{}, err
	}
	return reader, blob.Info{Exists: true, Size: int64(len(data))}, nil
}

func sliceReader(data []byte, offset, length int64) (io.ReadCloser, error) {
	size := int64(len(data))
	if offset < 0 || length < -1 || offset > size {
		return nil, fmt.Errorf("cache: invalid range offset=%d length=%d for %d bytes", offset, length, size)
	}
	end := size
	if length >= 0 && length < size-offset {
		end = offset + length
	}
	return io.NopCloser(bytes.NewReader(data[offset:end])), nil
}

type metrics struct {
	lookups      *prometheus.CounterVec
	fills        *prometheus.CounterVec
	writeThrough *prometheus.CounterVec
	evictions    prometheus.Counter
}

func newMetrics(registerer prometheus.Registerer, store *lru) (metrics, error) {
	m := metrics{
		lookups: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_cache_lookups_total",
			Help: "Cache lookups on the fetch path: hit, miss, bypass (object above the size limit), or busy (fill budget exhausted, read uncached).",
		}, []string{"result"}),
		fills: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_cache_fills_total",
			Help: "Cache fills by source (peer owner or object store) and outcome.",
		}, []string{"source", "outcome"}),
		writeThrough: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_cache_writethrough_total",
			Help: "Cacheable uploads by write-through outcome: stored locally (local), pushed to the owner (peer), or not buffered because the fill budget was exhausted (busy).",
		}, []string{"dest"}),
		evictions: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "da_store_cache_evictions_total",
			Help: "Cache entries evicted to stay within the byte budget.",
		}),
	}
	if registerer == nil {
		return m, nil
	}
	entries := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "da_store_cache_entries",
		Help: "Objects held in the cache.",
	}, func() float64 { count, _ := store.stats(); return float64(count) })
	size := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "da_store_cache_bytes",
		Help: "Bytes held in the cache.",
	}, func() float64 { _, held := store.stats(); return float64(held) })
	for _, collector := range []prometheus.Collector{m.lookups, m.fills, m.writeThrough, m.evictions, entries, size} {
		if err := registerer.Register(collector); err != nil {
			return metrics{}, err
		}
	}
	return m, nil
}

var (
	_ blob.Backend = (*Backend)(nil)
	_ blob.Opener  = (*Backend)(nil)
)
