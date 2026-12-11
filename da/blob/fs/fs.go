// Package fs provides a filesystem-backed immutable blob backend for local
// development and conformance tests.
package fs

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/sentioxyz/da-store/da/blob"
)

// Backend stores objects below a two-level hexadecimal fanout rooted at dir.
type Backend struct {
	root string
}

// New constructs a filesystem backend, creating its root when necessary.
func New(dir string) (*Backend, error) {
	if dir == "" {
		return nil, errors.New("blob/fs: empty root")
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("blob/fs: resolve root: %w", err)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("blob/fs: create root: %w", err)
	}
	return &Backend{root: root}, nil
}

func (b *Backend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	finalPath := b.objectPath(id)
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		return nil, fmt.Errorf("blob/fs: create fanout: %w", err)
	}
	file, err := os.CreateTemp(filepath.Dir(finalPath), ".upload-*")
	if err != nil {
		return nil, fmt.Errorf("blob/fs: create upload: %w", err)
	}
	return &writer{file: file, tempPath: file.Name(), finalPath: finalPath}, nil
}

func (b *Backend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if offset < 0 || length < -1 {
		return nil, fmt.Errorf("blob/fs: invalid range offset=%d length=%d", offset, length)
	}
	file, err := os.Open(b.objectPath(id))
	if err != nil {
		return nil, fmt.Errorf("blob/fs: open object: %w", err)
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		file.Close()
		return nil, fmt.Errorf("blob/fs: seek object: %w", err)
	}
	if length >= 0 {
		return &limitedReadCloser{Reader: io.LimitReader(file, length), closer: file}, nil
	}
	return file, nil
}

func (b *Backend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	if err := ctx.Err(); err != nil {
		return blob.Info{}, err
	}
	info, err := os.Stat(b.objectPath(id))
	if errors.Is(err, os.ErrNotExist) {
		return blob.Info{}, nil
	}
	if err != nil {
		return blob.Info{}, fmt.Errorf("blob/fs: stat object: %w", err)
	}
	if !info.Mode().IsRegular() {
		return blob.Info{}, errors.New("blob/fs: object is not a regular file")
	}
	return blob.Info{Exists: true, Size: info.Size()}, nil
}

func (b *Backend) objectPath(id blob.ID) string {
	hash := hex.EncodeToString(id.Hash[:])
	name := fmt.Sprintf("%s-%d", hash, id.Length)
	return filepath.Join(b.root, "p", hash[:2], hash[2:4], name)
}

type writer struct {
	mu        sync.Mutex
	file      *os.File
	tempPath  string
	finalPath string
	done      bool
}

func (w *writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return 0, errors.New("blob/fs: writer is closed")
	}
	return w.file.Write(p)
}

func (w *writer) Commit(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return errors.New("blob/fs: writer is closed")
	}
	w.done = true
	if err := ctx.Err(); err != nil {
		w.discard()
		return err
	}
	if err := w.file.Sync(); err != nil {
		w.discard()
		return fmt.Errorf("blob/fs: sync upload: %w", err)
	}
	if err := w.file.Close(); err != nil {
		os.Remove(w.tempPath)
		return fmt.Errorf("blob/fs: close upload: %w", err)
	}

	// Link publishes the fully-written inode atomically and, unlike Rename,
	// refuses to replace an existing destination. Removing the temporary name
	// afterwards leaves exactly the create-if-not-exists object.
	err := os.Link(w.tempPath, w.finalPath)
	removeErr := os.Remove(w.tempPath)
	if errors.Is(err, os.ErrExist) {
		return blob.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("blob/fs: publish upload: %w", err)
	}
	if removeErr != nil {
		return fmt.Errorf("blob/fs: remove upload name: %w", removeErr)
	}
	return nil
}

func (w *writer) Abort() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return
	}
	w.done = true
	w.discard()
}

func (w *writer) discard() {
	if w.file != nil {
		w.file.Close()
	}
	os.Remove(w.tempPath)
}

type limitedReadCloser struct {
	io.Reader
	closer io.Closer
}

func (r *limitedReadCloser) Close() error {
	return r.closer.Close()
}

var _ blob.Backend = (*Backend)(nil)
