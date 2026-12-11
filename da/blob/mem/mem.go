// Package mem provides an in-memory immutable blob backend for development
// and conformance tests.
package mem

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/sentioxyz/da-store/da/blob"
)

// Backend stores committed objects in process memory.
type Backend struct {
	mu      sync.RWMutex
	objects map[blob.ID][]byte
}

// New constructs an empty backend.
func New() *Backend {
	return &Backend{objects: make(map[blob.ID][]byte)}
}

func (b *Backend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &writer{backend: b, id: id}, nil
}

func (b *Backend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.RLock()
	data, ok := b.objects[id]
	b.mu.RUnlock()
	if !ok {
		return nil, errors.New("blob/mem: object not found")
	}
	if offset < 0 || offset > int64(len(data)) || length < -1 {
		return nil, fmt.Errorf("blob/mem: invalid range offset=%d length=%d", offset, length)
	}

	reader := bytes.NewReader(data[offset:])
	if length >= 0 {
		return io.NopCloser(io.LimitReader(reader, length)), nil
	}
	return io.NopCloser(reader), nil
}

func (b *Backend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	if err := ctx.Err(); err != nil {
		return blob.Info{}, err
	}
	b.mu.RLock()
	data, ok := b.objects[id]
	b.mu.RUnlock()
	if !ok {
		return blob.Info{}, nil
	}
	return blob.Info{Exists: true, Size: int64(len(data))}, nil
}

type writer struct {
	mu      sync.Mutex
	backend *Backend
	id      blob.ID
	buffer  bytes.Buffer
	done    bool
}

func (w *writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return 0, errors.New("blob/mem: writer is closed")
	}
	return w.buffer.Write(p)
}

func (w *writer) Commit(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return errors.New("blob/mem: writer is closed")
	}
	if err := ctx.Err(); err != nil {
		w.done = true
		w.buffer.Reset()
		return err
	}

	w.backend.mu.Lock()
	defer w.backend.mu.Unlock()
	w.done = true
	if _, exists := w.backend.objects[w.id]; exists {
		w.buffer.Reset()
		return blob.ErrAlreadyExists
	}
	w.backend.objects[w.id] = bytes.Clone(w.buffer.Bytes())
	w.buffer.Reset()
	return nil
}

func (w *writer) Abort() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return
	}
	w.done = true
	w.buffer.Reset()
}

var _ blob.Backend = (*Backend)(nil)
