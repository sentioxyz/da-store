package core

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/faultinject"
	"github.com/sentioxyz/da-store/da/blob/mem"
)

func TestFetchSpecBudgetIsolatesBlockedReader(t *testing.T) {
	inner := mem.New()
	put := testPutEngine(inner)
	const blockedIndex = 3
	payloads := make([][]byte, 8)
	specs := make([]FetchSpec, 8)
	var blockedID blob.ID
	for index := range specs {
		payloads[index] = bytes.Repeat([]byte{byte(index + 1)}, 12)
		stored, err := put.PutInline(context.Background(), headerFor(payloads[index]), payloads[index])
		if err != nil || stored.Code != PutCodeOK {
			t.Fatalf("seed %d = %+v, %v", index, stored, err)
		}
		specs[index] = FetchSpec{PayloadRef: stored.PayloadRef}
		if index == blockedIndex {
			id, ok := ParseRef(stored.PayloadRef)
			if !ok {
				t.Fatalf("parse blocked ref %q", stored.PayloadRef)
			}
			blockedID = blob.ID{Hash: id.Hash, Length: id.Length}
		}
	}

	backend := faultinject.New(inner, faultinject.Config{ReadBlocked: map[blob.ID]bool{blockedID: true}})
	const budget = 30 * time.Millisecond
	engine := NewFetchEngine(backend, Limits{MaxChunkBytes: 4, FetchSpecBudget: budget})
	ctx, cancel := context.WithTimeout(context.Background(), 10*budget)
	defer cancel()
	started := time.Now()
	var frames []FetchFrame
	if err := engine.Fetch(ctx, specs, func(frame FetchFrame) error {
		frames = append(frames, frame)
		return nil
	}); err != nil {
		t.Fatalf("Fetch = %v, want per-spec INTERNAL and stream OK", err)
	}
	if elapsed := time.Since(started); elapsed > 5*budget {
		t.Fatalf("Fetch took %s, want budget-scale completion", elapsed)
	}

	wants := make([][]byte, len(payloads))
	codes := make([]FetchCode, len(payloads))
	for index := range wants {
		codes[index] = FetchCodeOK
		wants[index] = payloads[index]
	}
	wants[blockedIndex] = nil
	codes[blockedIndex] = FetchCodeInternal
	assertFetchResults(t, frames, wants, codes)
}

func TestFetchRangesAndAttribution(t *testing.T) {
	backend := mem.New()
	put := testPutEngine(backend)
	payloads := [][]byte{[]byte("abcdefghij"), []byte("0123456789")}
	refs := make([]string, len(payloads))
	for index, payload := range payloads {
		result, err := put.PutInline(context.Background(), headerFor(payload), payload)
		if err != nil || result.Code != PutCodeOK {
			t.Fatalf("seed %d = %+v, %v", index, result, err)
		}
		refs[index] = result.PayloadRef
	}

	engine := NewFetchEngine(backend, Limits{MaxChunkBytes: 3})
	frames := collectFetch(t, engine, []FetchSpec{
		{PayloadRef: refs[0], HasRange: true, Offset: 2, Length: 4},
		{PayloadRef: refs[1], HasRange: true, Offset: 7, Length: 20},
		{PayloadRef: refs[0], HasRange: true, Offset: 5, Length: 0},
	})
	wants := [][]byte{[]byte("cdef"), []byte("789"), []byte("fghij")}
	assertFetchResults(t, frames, wants, []FetchCode{FetchCodeOK, FetchCodeOK, FetchCodeOK})
}

func TestFetchPreFrameFailures(t *testing.T) {
	backend := mem.New()
	put := testPutEngine(backend)
	payload := []byte("payload")
	stored, err := put.PutInline(context.Background(), headerFor(payload), payload)
	if err != nil {
		t.Fatal(err)
	}
	missing := MintRef(ContentID{Hash: [32]byte{1}, Length: 1})

	engine := NewFetchEngine(backend, Limits{MaxChunkBytes: 4})
	frames := collectFetch(t, engine, []FetchSpec{
		{PayloadRef: "invalid"},
		{PayloadRef: missing},
		{PayloadRef: stored.PayloadRef, HasRange: true, Offset: uint64(len(payload))},
	})
	wants := []FetchCode{FetchCodeNotFound, FetchCodeNotFound, FetchCodeOffsetOutOfRange}
	for index, want := range wants {
		var count int
		for _, frame := range frames {
			if frame.SpecIndex != uint32(index) {
				continue
			}
			count++
			if frame.Kind != FetchFrameEnd || frame.Code != want || frame.ServedLength != 0 {
				t.Fatalf("spec %d frame = %+v, want only End(%v)", index, frame, want)
			}
		}
		if count != 1 {
			t.Fatalf("spec %d frame count = %d, want 1", index, count)
		}
	}
}

func TestFetchEarlyEOFReportsActualServedLength(t *testing.T) {
	payload := []byte("short")
	id := ContentID{Hash: headerHash(headerFor(payload)), Length: 10}
	backend := &shortReadBackend{id: blob.ID{Hash: id.Hash, Length: id.Length}, data: payload}
	engine := NewFetchEngine(backend, Limits{MaxChunkBytes: 4})
	frames := collectFetch(t, engine, []FetchSpec{{PayloadRef: MintRef(id)}})

	var data []byte
	var end *FetchFrame
	for index := range frames {
		frame := &frames[index]
		if frame.Kind == FetchFrameData {
			data = append(data, frame.Chunk...)
		}
		if frame.Kind == FetchFrameEnd {
			end = frame
		}
	}
	if !bytes.Equal(data, payload) {
		t.Fatalf("data = %q, want %q", data, payload)
	}
	if end == nil || end.Code != FetchCodeInternal || end.ServedLength != uint64(len(payload)) {
		t.Fatalf("end = %+v, want INTERNAL served=%d", end, len(payload))
	}
}

func TestFetchUsesSingleWriter(t *testing.T) {
	backend := mem.New()
	put := testPutEngine(backend)
	var specs []FetchSpec
	for i := 0; i < 12; i++ {
		payload := bytes.Repeat([]byte{byte(i + 1)}, 32)
		result, err := put.PutInline(context.Background(), headerFor(payload), payload)
		if err != nil {
			t.Fatal(err)
		}
		specs = append(specs, FetchSpec{PayloadRef: result.PayloadRef})
	}

	engine := NewFetchEngine(backend, Limits{MaxChunkBytes: 2})
	var mu sync.Mutex
	inSend := false
	ends := 0
	err := engine.Fetch(context.Background(), specs, func(frame FetchFrame) error {
		mu.Lock()
		if inSend {
			mu.Unlock()
			return errors.New("concurrent send")
		}
		inSend = true
		mu.Unlock()

		if frame.Kind == FetchFrameEnd {
			ends++
		}

		mu.Lock()
		inSend = false
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if ends != len(specs) {
		t.Fatalf("End count = %d, want %d", ends, len(specs))
	}
}

func collectFetch(t *testing.T, engine *FetchEngine, specs []FetchSpec) []FetchFrame {
	t.Helper()
	var frames []FetchFrame
	if err := engine.Fetch(context.Background(), specs, func(frame FetchFrame) error {
		frames = append(frames, frame)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return frames
}

// ctxAwareBackend mimics the GCS reader contract: an expired context fails
// the next Read. The mem backend alone ignores ctx mid-read, which would let
// a whole-spec deadline regression pass unnoticed.
type ctxAwareBackend struct {
	blob.Backend
}

func (b *ctxAwareBackend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	reader, err := b.Backend.NewRangeReader(ctx, id, offset, length)
	if err != nil {
		return nil, err
	}
	return &ctxAwareReader{ReadCloser: reader, ctx: ctx}, nil
}

type ctxAwareReader struct {
	io.ReadCloser
	ctx context.Context
}

func (r *ctxAwareReader) Read(buffer []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.ReadCloser.Read(buffer)
}

// slowReadBackend delays every chunk read: each individual backend wait stays
// under the budget while the whole transfer takes several budgets.
type slowReadBackend struct {
	blob.Backend
	delay time.Duration
}

func (b *slowReadBackend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	reader, err := b.Backend.NewRangeReader(ctx, id, offset, length)
	if err != nil {
		return nil, err
	}
	return &slowReader{ReadCloser: reader, delay: b.delay}, nil
}

type slowReader struct {
	io.ReadCloser
	delay time.Duration
}

func (r *slowReader) Read(buffer []byte) (int, error) {
	time.Sleep(r.delay)
	return r.ReadCloser.Read(buffer)
}

// TestFetchSlowButProgressingBackendOutlivesBudget pins the FetchSpecBudget
// semantics: a healthy transfer whose every backend read answers within the
// budget must complete even when the whole spec takes several budgets.
func TestFetchSlowButProgressingBackendOutlivesBudget(t *testing.T) {
	inner := mem.New()
	put := testPutEngine(inner)
	payload := bytes.Repeat([]byte("s"), 40)
	stored, err := put.PutInline(context.Background(), headerFor(payload), payload)
	if err != nil || stored.Code != PutCodeOK {
		t.Fatalf("seed = %+v, %v", stored, err)
	}
	const budget = 60 * time.Millisecond
	backend := &ctxAwareBackend{Backend: &slowReadBackend{Backend: inner, delay: 25 * time.Millisecond}}
	engine := NewFetchEngine(backend, Limits{MaxChunkBytes: 4, FetchSpecBudget: budget})
	started := time.Now()
	var frames []FetchFrame
	err = engine.Fetch(context.Background(), []FetchSpec{{PayloadRef: stored.PayloadRef}}, func(frame FetchFrame) error {
		frames = append(frames, frame)
		return nil
	})
	if err != nil {
		t.Fatalf("Fetch = %v", err)
	}
	if elapsed := time.Since(started); elapsed <= budget {
		t.Fatalf("transfer took %s; too fast to prove it outlived the %s budget", elapsed, budget)
	}
	assertFetchResults(t, frames, [][]byte{payload}, []FetchCode{FetchCodeOK})
}

// TestFetchSlowClientSendDoesNotTripBudget pins the other half of the
// semantics: downstream backpressure (a slow client draining the stream) must
// never count against the backend budget.
func TestFetchSlowClientSendDoesNotTripBudget(t *testing.T) {
	inner := mem.New()
	put := testPutEngine(inner)
	payload := bytes.Repeat([]byte("c"), 48)
	stored, err := put.PutInline(context.Background(), headerFor(payload), payload)
	if err != nil || stored.Code != PutCodeOK {
		t.Fatalf("seed = %+v, %v", stored, err)
	}
	const budget = 30 * time.Millisecond
	engine := NewFetchEngine(&ctxAwareBackend{Backend: inner}, Limits{MaxChunkBytes: 4, FetchSpecBudget: budget})
	started := time.Now()
	var frames []FetchFrame
	err = engine.Fetch(context.Background(), []FetchSpec{{PayloadRef: stored.PayloadRef}}, func(frame FetchFrame) error {
		if frame.Kind == FetchFrameData {
			time.Sleep(budget / 2)
		}
		frames = append(frames, frame)
		return nil
	})
	if err != nil {
		t.Fatalf("Fetch = %v", err)
	}
	if elapsed := time.Since(started); elapsed <= 3*budget {
		t.Fatalf("transfer took %s; too fast to prove the client outlived the %s budget", elapsed, budget)
	}
	assertFetchResults(t, frames, [][]byte{payload}, []FetchCode{FetchCodeOK})
}

func assertFetchResults(t *testing.T, frames []FetchFrame, wants [][]byte, codes []FetchCode) {
	t.Helper()
	got := make([][]byte, len(wants))
	ends := make([]*FetchFrame, len(wants))
	for index := range frames {
		frame := &frames[index]
		if int(frame.SpecIndex) >= len(wants) {
			t.Fatalf("unexpected spec_index %d", frame.SpecIndex)
		}
		switch frame.Kind {
		case FetchFrameData:
			got[frame.SpecIndex] = append(got[frame.SpecIndex], frame.Chunk...)
		case FetchFrameEnd:
			if ends[frame.SpecIndex] != nil {
				t.Fatalf("duplicate End for spec %d", frame.SpecIndex)
			}
			ends[frame.SpecIndex] = frame
		}
	}
	for index, want := range wants {
		if !bytes.Equal(got[index], want) {
			t.Errorf("spec %d data = %q, want %q", index, got[index], want)
		}
		if ends[index] == nil || ends[index].Code != codes[index] || ends[index].ServedLength != uint64(len(want)) {
			t.Errorf("spec %d end = %+v, want code=%v served=%d", index, ends[index], codes[index], len(want))
		}
	}
}

func headerHash(header *PutHeader) [32]byte {
	var hash [32]byte
	for i := range hash {
		var high, low byte
		for digitIndex, target := range []*byte{&high, &low} {
			char := header.PayloadHash[2+i*2+digitIndex]
			if char >= 'a' {
				*target = char - 'a' + 10
			} else {
				*target = char - '0'
			}
		}
		hash[i] = high<<4 | low
	}
	return hash
}

type shortReadBackend struct {
	id   blob.ID
	data []byte
}

func (*shortReadBackend) NewWriter(context.Context, blob.ID) (blob.Writer, error) {
	return nil, errors.New("unused")
}

func (b *shortReadBackend) NewRangeReader(context.Context, blob.ID, int64, int64) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(b.data)), nil
}

func (b *shortReadBackend) Stat(context.Context, blob.ID) (blob.Info, error) {
	return blob.Info{Exists: true, Size: int64(b.id.Length)}, nil
}
