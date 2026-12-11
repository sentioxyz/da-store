// Package faultinject wraps a blob backend with deterministic test faults.
package faultinject

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/sentioxyz/da-store/da/blob"
)

// ErrInjectedRead marks the configured mid-read failure.
var ErrInjectedRead = errors.New("blob/faultinject: injected read failure")

// Config is copied by New. ReadFaultAfter counts bytes from the start of each
// range reader. StatMissing remains active until a repair writer commits or
// collides with an already-available immutable object.
type Config struct {
	ReadFaultAfter map[blob.ID]int64
	ReadBlocked    map[blob.ID]bool
	StatError      map[blob.ID]error
	StatMissing    map[blob.ID]bool
}

// Backend applies faults while delegating storage to another backend.
type Backend struct {
	inner   blob.Backend
	mu      sync.RWMutex
	read    map[blob.ID]int64
	blocked map[blob.ID]bool
	statErr map[blob.ID]error
	missing map[blob.ID]bool
}

// New wraps inner with a copy of config.
func New(inner blob.Backend, config Config) *Backend {
	backend := &Backend{
		inner:   inner,
		read:    make(map[blob.ID]int64, len(config.ReadFaultAfter)),
		blocked: make(map[blob.ID]bool, len(config.ReadBlocked)),
		statErr: make(map[blob.ID]error, len(config.StatError)),
		missing: make(map[blob.ID]bool, len(config.StatMissing)),
	}
	for id, after := range config.ReadFaultAfter {
		backend.read[id] = after
	}
	for id, blocked := range config.ReadBlocked {
		if blocked {
			backend.blocked[id] = true
		}
	}
	for id, err := range config.StatError {
		if err != nil {
			backend.statErr[id] = err
		}
	}
	for id, missing := range config.StatMissing {
		if missing {
			backend.missing[id] = true
		}
	}
	return backend
}

// SetReadFault configures one ID to fail after exactly after bytes per reader.
// A negative value clears the fault.
func (b *Backend) SetReadFault(id blob.ID, after int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if after < 0 {
		delete(b.read, id)
		return
	}
	b.read[id] = after
}

// SetStatMissing toggles the logical out-of-band-missing state for one ID.
func (b *Backend) SetStatMissing(id blob.ID, missing bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !missing {
		delete(b.missing, id)
		return
	}
	b.missing[id] = true
}

// SetStatError injects an error for one ID. A nil error clears the fault.
func (b *Backend) SetStatError(id blob.ID, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil {
		delete(b.statErr, id)
		return
	}
	b.statErr[id] = err
}

func (b *Backend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	writer, err := b.inner.NewWriter(ctx, id)
	if err != nil {
		return nil, err
	}
	return &repairWriter{Writer: writer, backend: b, id: id}, nil
}

func (b *Backend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	reader, err := b.inner.NewRangeReader(ctx, id, offset, length)
	if err != nil {
		return nil, err
	}
	b.mu.RLock()
	after, injected := b.read[id]
	blocked := b.blocked[id]
	b.mu.RUnlock()
	if blocked {
		return &blockedReader{ReadCloser: reader, ctx: ctx}, nil
	}
	if !injected {
		return reader, nil
	}
	return &faultReader{ReadCloser: reader, remaining: after}, nil
}

type blockedReader struct {
	io.ReadCloser
	ctx context.Context
}

func (r *blockedReader) Read([]byte) (int, error) {
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}

func (b *Backend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	b.mu.RLock()
	injectedErr := b.statErr[id]
	missing := b.missing[id]
	b.mu.RUnlock()
	if injectedErr != nil {
		return blob.Info{}, injectedErr
	}
	if missing {
		return blob.Info{}, nil
	}
	return b.inner.Stat(ctx, id)
}

func (b *Backend) repairComplete(id blob.ID) {
	b.mu.Lock()
	delete(b.missing, id)
	b.mu.Unlock()
}

type repairWriter struct {
	blob.Writer
	backend *Backend
	id      blob.ID
}

func (w *repairWriter) Commit(ctx context.Context) error {
	err := w.Writer.Commit(ctx)
	if err == nil || errors.Is(err, blob.ErrAlreadyExists) {
		w.backend.repairComplete(w.id)
	}
	return err
}

type faultReader struct {
	io.ReadCloser
	remaining int64
}

func (r *faultReader) Read(buffer []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, ErrInjectedRead
	}
	limited := buffer
	cut := false
	if int64(len(limited)) > r.remaining {
		limited = limited[:r.remaining]
		cut = true
	}
	read, err := r.ReadCloser.Read(limited)
	r.remaining -= int64(read)
	if err == nil && cut && int64(read) == int64(len(limited)) {
		return read, ErrInjectedRead
	}
	return read, err
}

var _ blob.Backend = (*Backend)(nil)
