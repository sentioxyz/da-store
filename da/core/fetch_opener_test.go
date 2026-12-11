package core

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/mem"
)

// openerBackend counts round trips of a backend that implements blob.Opener.
type openerBackend struct {
	blob.Backend
	mu    sync.Mutex
	stats int
	opens int
}

func (b *openerBackend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	b.mu.Lock()
	b.stats++
	b.mu.Unlock()
	return b.Backend.Stat(ctx, id)
}

func (b *openerBackend) Open(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, blob.Info, error) {
	b.mu.Lock()
	b.opens++
	b.mu.Unlock()
	info, err := b.Backend.Stat(ctx, id)
	if err != nil || !info.Exists {
		return nil, info, err
	}
	reader, err := b.Backend.NewRangeReader(ctx, id, offset, length)
	return reader, info, err
}

func TestFetchUsesOneRoundTripWithOpener(t *testing.T) {
	inner := mem.New()
	payload := []byte("one round trip")
	stored, err := testPutEngine(inner).PutInline(context.Background(), headerFor(payload), payload)
	if err != nil || stored.Code != PutCodeOK {
		t.Fatalf("seed = %+v, %v", stored, err)
	}
	backend := &openerBackend{Backend: inner}
	engine := NewFetchEngine(backend, Limits{MaxChunkBytes: 4})
	missing := MintRef(ContentID{Hash: [32]byte{1}, Length: 3})
	specs := []FetchSpec{
		{PayloadRef: stored.PayloadRef},
		{PayloadRef: stored.PayloadRef, HasRange: true, Offset: 4, Length: 5},
		{PayloadRef: missing},
		{PayloadRef: missing, HasRange: true, Offset: 3},
		{PayloadRef: stored.PayloadRef, HasRange: true, Offset: uint64(len(payload))},
	}
	var frames []FetchFrame
	if err := engine.Fetch(context.Background(), specs, func(frame FetchFrame) error {
		frames = append(frames, frame)
		return nil
	}); err != nil {
		t.Fatalf("Fetch = %v", err)
	}
	assertFetchResults(t, frames,
		[][]byte{payload, payload[4:9], nil, nil, nil},
		[]FetchCode{FetchCodeOK, FetchCodeOK, FetchCodeNotFound, FetchCodeNotFound, FetchCodeOffsetOutOfRange})
	// Readable specs open once and never stat; specs whose offset is past
	// the declared length stat to decide NOT_FOUND vs OFFSET_OUT_OF_RANGE.
	if backend.opens != 3 || backend.stats != 2 {
		t.Fatalf("opens = %d, stats = %d; want 3 opens and 2 stats", backend.opens, backend.stats)
	}
}
