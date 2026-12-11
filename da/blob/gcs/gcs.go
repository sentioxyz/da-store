// Package gcs provides the production immutable payload backend.
package gcs

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"

	"cloud.google.com/go/storage"
	"github.com/sentioxyz/da-store/da/blob"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Backend stores immutable objects in one payload bucket.
type Backend struct {
	bucket *storage.BucketHandle
}

// New binds a backend to bucket using an existing shared GCS client.
func New(client *storage.Client, bucket string) (*Backend, error) {
	if client == nil {
		return nil, errors.New("blob/gcs: nil client")
	}
	if bucket == "" {
		return nil, errors.New("blob/gcs: empty bucket")
	}
	return &Backend{bucket: client.Bucket(bucket)}, nil
}

func (b *Backend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	uploadCtx, cancel := context.WithCancel(ctx)
	writer := b.bucket.Object(objectName(id)).If(storage.Conditions{DoesNotExist: true}).NewWriter(uploadCtx)
	return &writerAdapter{writer: writer, cancel: cancel}, nil
}

func (b *Backend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length < -1 {
		return nil, fmt.Errorf("blob/gcs: invalid range offset=%d length=%d", offset, length)
	}
	reader, err := b.bucket.Object(objectName(id)).NewRangeReader(ctx, offset, length)
	if err != nil {
		return nil, fmt.Errorf("blob/gcs: open range: %w", err)
	}
	return reader, nil
}

// Open is one object read: the reader's attributes carry the object size,
// so the fetch path needs no separate attributes request.
func (b *Backend) Open(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, blob.Info, error) {
	if offset < 0 || length < -1 {
		return nil, blob.Info{}, fmt.Errorf("blob/gcs: invalid range offset=%d length=%d", offset, length)
	}
	reader, err := b.bucket.Object(objectName(id)).NewRangeReader(ctx, offset, length)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil, blob.Info{}, nil
	}
	if err != nil {
		return nil, blob.Info{}, fmt.Errorf("blob/gcs: open range: %w", err)
	}
	return reader, blob.Info{Exists: true, Size: reader.Attrs.Size}, nil
}

func (b *Backend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	attrs, err := b.bucket.Object(objectName(id)).Attrs(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return blob.Info{}, nil
	}
	if err != nil {
		return blob.Info{}, fmt.Errorf("blob/gcs: stat object: %w", err)
	}
	return blob.Info{Exists: true, Size: attrs.Size}, nil
}

func objectName(id blob.ID) string {
	return "p/" + hex.EncodeToString(id.Hash[:]) + "-" + strconv.FormatUint(id.Length, 10)
}

type writerAdapter struct {
	mu        sync.Mutex
	writer    *storage.Writer
	cancel    context.CancelFunc
	done      bool
	collision bool
}

func (w *writerAdapter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return 0, errors.New("blob/gcs: writer is closed")
	}
	if w.collision {
		return len(data), nil
	}
	written, err := w.writer.Write(data)
	if isPreconditionFailure(err) {
		// A resumable upload may discover the create collision before Close.
		// Drain subsequent bytes and surface the collision only from Commit,
		// matching blob.Writer's atomic commit contract.
		w.collision = true
		w.cancel()
		return len(data), nil
	}
	return written, err
}

func (w *writerAdapter) Commit(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return errors.New("blob/gcs: writer is closed")
	}
	w.done = true
	defer w.cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if w.collision {
		return blob.ErrAlreadyExists
	}
	if err := w.writer.Close(); err != nil {
		if isPreconditionFailure(err) {
			return blob.ErrAlreadyExists
		}
		return fmt.Errorf("blob/gcs: commit upload: %w", err)
	}
	return nil
}

func (w *writerAdapter) Abort() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return
	}
	w.done = true
	w.cancel()
	_ = w.writer.Close()
}

func isPreconditionFailure(err error) bool {
	if err == nil {
		return false
	}
	var apiError *googleapi.Error
	return errors.As(err, &apiError) && apiError.Code == http.StatusPreconditionFailed ||
		status.Code(err) == codes.FailedPrecondition
}

var (
	_ blob.Backend = (*Backend)(nil)
	_ blob.Opener  = (*Backend)(nil)
)
