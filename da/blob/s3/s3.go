// Package s3 provides the immutable payload backend over the S3 protocol
// (Cloudflare R2 in production, MinIO in tests).
//
// Immutability is not enforced here: R2 tokens cannot be write-without-
// delete, so the payload bucket carries an indefinite Bucket Lock. This
// package only guarantees that it never commits bytes the caller did not
// Commit (see writer).
package s3

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/s3client"
)

// Backend stores immutable objects in one payload bucket.
type Backend struct {
	client *s3.Client
	bucket string
	prefix string
}

// Option configures a Backend.
type Option func(*Backend)

// WithKeyPrefix prepends prefix to every object key. Production uses no
// prefix; tests use one per run to isolate objects in a shared, locked
// bucket.
func WithKeyPrefix(prefix string) Option {
	return func(b *Backend) { b.prefix = prefix }
}

// New binds a backend to bucket using an existing shared S3 client.
func New(client *s3.Client, bucket string, options ...Option) (*Backend, error) {
	if client == nil {
		return nil, errors.New("blob/s3: nil client")
	}
	if bucket == "" {
		return nil, errors.New("blob/s3: empty bucket")
	}
	backend := &Backend{client: client, bucket: bucket}
	for _, option := range options {
		option(backend)
	}
	return backend, nil
}

// ObjectName is the payload object key for id, without any key prefix. It
// matches the GCS backend, so a bucket copy needs no renames.
func ObjectName(id blob.ID) string {
	return "p/" + hex.EncodeToString(id.Hash[:]) + "-" + strconv.FormatUint(id.Length, 10)
}

// Object is one listed payload object.
type Object struct {
	ID   blob.ID
	Size int64
}

// All lists every payload object in ascending order of ID.String. Keys that
// are not payload names are skipped. A listing error is yielded last.
func (b *Backend) All(ctx context.Context) iter.Seq2[Object, error] {
	return func(yield func(Object, error) bool) {
		prefix := b.prefix + "p/"
		pager := s3.NewListObjectsV2Paginator(b.client, &s3.ListObjectsV2Input{Bucket: aws.String(b.bucket), Prefix: aws.String(prefix)})
		for pager.HasMorePages() {
			page, err := pager.NextPage(ctx)
			if err != nil {
				yield(Object{}, fmt.Errorf("blob/s3: list payloads: %w", err))
				return
			}
			for _, object := range page.Contents {
				id, err := blob.ParseID(strings.TrimPrefix(aws.ToString(object.Key), prefix))
				if err != nil {
					continue
				}
				if !yield(Object{ID: id, Size: aws.ToInt64(object.Size)}, nil) {
					return
				}
			}
		}
	}
}

func (b *Backend) key(id blob.ID) string { return b.prefix + ObjectName(id) }

func (b *Backend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if id.Length > uint64(1<<63-1) {
		return nil, fmt.Errorf("blob/s3: length %d overflows int64", id.Length)
	}
	uploadCtx, cancel := context.WithCancel(ctx)
	w := &writer{backend: b, key: b.key(id), length: id.Length, ctx: uploadCtx, cancel: cancel}
	if id.Length > 0 {
		reader, pipe := io.Pipe()
		w.pipe = pipe
		w.result = make(chan error, 1)
		go func() {
			err := b.put(uploadCtx, w.key, pipeBody{reader}, int64(id.Length))
			if err != nil {
				// Unblock a writer still feeding the pipe after an early
				// answer (e.g. a 412 sent before the body was read).
				_ = reader.CloseWithError(err)
			}
			w.result <- err
		}()
	}
	return w, nil
}

// pipeBody hides the *io.PipeReader type from smithy-go, which sends a pipe
// with chunked transfer encoding and no Content-Length. The request must
// declare the length: S3 needs it, and the writer's withheld byte only
// prevents a commit if the server knows how many bytes to expect.
type pipeBody struct{ io.Reader }

// put creates key with body, failing if key exists. A streamed body cannot
// be rewound, so the request is signed UNSIGNED-PAYLOAD and never retried
// by the SDK; the caller retries the whole put.
func (b *Backend) put(ctx context.Context, key string, body io.Reader, length int64) error {
	_, err := b.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(b.bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentLength: aws.Int64(length),
		IfNoneMatch:   aws.String("*"),
	}, s3.WithAPIOptions(v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware), func(options *s3.Options) {
		options.Retryer = aws.NopRetryer{}
	})
	return err
}

func (b *Backend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length < -1 {
		return nil, fmt.Errorf("blob/s3: invalid range offset=%d length=%d", offset, length)
	}
	if length == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	input := &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(b.key(id))}
	switch {
	case length > 0:
		input.Range = aws.String(fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	case offset > 0:
		input.Range = aws.String(fmt.Sprintf("bytes=%d-", offset))
	}
	// No Range for a whole-object read: "bytes=0-" on an empty object is
	// unsatisfiable (416).
	output, err := b.client.GetObject(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("blob/s3: open range: %w", err)
	}
	return output.Body, nil
}

// Open is one GET: the object's total size comes from Content-Range (a
// range read) or Content-Length (a whole read), so the fetch path needs no
// HEAD first.
func (b *Backend) Open(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, blob.Info, error) {
	if offset < 0 || length < -1 {
		return nil, blob.Info{}, fmt.Errorf("blob/s3: invalid range offset=%d length=%d", offset, length)
	}
	if length == 0 {
		info, err := b.Stat(ctx, id)
		if err != nil || !info.Exists {
			return nil, info, err
		}
		return io.NopCloser(bytes.NewReader(nil)), info, nil
	}
	input := &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(b.key(id))}
	switch {
	case length > 0:
		input.Range = aws.String(fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	case offset > 0:
		input.Range = aws.String(fmt.Sprintf("bytes=%d-", offset))
	}
	output, err := b.client.GetObject(ctx, input)
	if s3client.IsNotFound(err) {
		return nil, blob.Info{}, nil
	}
	if err != nil {
		return nil, blob.Info{}, fmt.Errorf("blob/s3: open range: %w", err)
	}
	size := aws.ToInt64(output.ContentLength)
	if input.Range != nil {
		total, err := contentRangeTotal(aws.ToString(output.ContentRange))
		if err != nil {
			_ = output.Body.Close()
			return nil, blob.Info{}, fmt.Errorf("blob/s3: open range: %w", err)
		}
		size = total
	}
	return output.Body, blob.Info{Exists: true, Size: size}, nil
}

// contentRangeTotal parses the complete length of "bytes <first>-<last>/<total>".
func contentRangeTotal(header string) (int64, error) {
	_, total, found := strings.Cut(header, "/")
	if !found || !strings.HasPrefix(header, "bytes ") {
		return 0, fmt.Errorf("malformed Content-Range %q", header)
	}
	size, err := strconv.ParseInt(total, 10, 64)
	if err != nil || size < 0 {
		return 0, fmt.Errorf("malformed Content-Range %q", header)
	}
	return size, nil
}

func (b *Backend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	output, err := b.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(b.key(id))})
	if s3client.IsNotFound(err) {
		return blob.Info{}, nil
	}
	if err != nil {
		return blob.Info{}, fmt.Errorf("blob/s3: stat object: %w", err)
	}
	return blob.Info{Exists: true, Size: aws.ToInt64(output.ContentLength)}, nil
}

// isCollision reports the "object already exists" answer of a
// create-if-absent: 412, or 409 from a Bucket Lock, which R2 checks before
// the precondition.
func isCollision(err error) bool {
	return s3client.IsPreconditionFailed(err) || s3client.IsLocked(err)
}

var errAborted = errors.New("blob/s3: upload aborted")

// writer streams one payload into a single PutObject.
//
// S3 commits an object as soon as it has received Content-Length bytes,
// unlike a GCS resumable upload, which commits only on Close. The core
// streams every byte before deciding between Commit and Abort, so a plain
// pipe would let a payload that fails verification become visible, and a
// locked bucket would keep it forever. The writer therefore never lets the
// request see the declared length before Commit:
//
//   - at most length bytes are accepted (more is an error), and
//   - the last byte written so far is withheld, so the pipe carries at most
//     length-1 bytes until Commit writes the withheld byte.
//
// A zero-length payload sends its request from Commit.
type writer struct {
	backend *Backend
	key     string
	length  uint64
	ctx     context.Context
	cancel  context.CancelFunc

	pipe   *io.PipeWriter // nil for length 0
	result chan error     // nil for length 0

	mu        sync.Mutex
	accepted  uint64
	held      byte
	hasHeld   bool
	done      bool
	collision bool
	putErr    error
	putDone   bool
}

func (w *writer) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return 0, errors.New("blob/s3: writer is closed")
	}
	if len(data) == 0 {
		return 0, nil
	}
	if w.collision {
		return len(data), nil
	}
	if uint64(len(data)) > w.length-w.accepted {
		return 0, fmt.Errorf("blob/s3: write exceeds declared length %d", w.length)
	}
	w.accepted += uint64(len(data))
	if w.hasHeld {
		if err := w.send([]byte{w.held}); err != nil {
			return w.writeFailed(len(data), err)
		}
	}
	if err := w.send(data[:len(data)-1]); err != nil {
		return w.writeFailed(len(data), err)
	}
	w.held, w.hasHeld = data[len(data)-1], true
	return len(data), nil
}

func (w *writer) send(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	_, err := w.pipe.Write(data)
	return err
}

// writeFailed handles a pipe write that failed because the request already
// ended. A collision is drained and surfaced only from Commit, matching
// blob.Writer's atomic commit contract.
func (w *writer) writeFailed(n int, err error) (int, error) {
	if putErr := w.waitLocked(); isCollision(putErr) {
		w.collision = true
		return n, nil
	} else if putErr != nil {
		return 0, fmt.Errorf("blob/s3: upload: %w", putErr)
	}
	return 0, fmt.Errorf("blob/s3: upload: %w", err)
}

// waitLocked returns the request's outcome, waiting for it once.
func (w *writer) waitLocked() error {
	if !w.putDone {
		w.putErr = <-w.result
		w.putDone = true
	}
	return w.putErr
}

func (w *writer) Commit(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return errors.New("blob/s3: writer is closed")
	}
	w.done = true
	defer w.cancel()
	if err := ctx.Err(); err != nil {
		w.abortLocked()
		return err
	}
	if w.collision {
		return blob.ErrAlreadyExists
	}
	if w.accepted != w.length {
		w.abortLocked()
		return fmt.Errorf("blob/s3: commit after %d of %d declared bytes", w.accepted, w.length)
	}
	var err error
	if w.length == 0 {
		err = w.backend.put(w.ctx, w.key, bytes.NewReader(nil), 0)
	} else {
		if sendErr := w.send([]byte{w.held}); sendErr == nil {
			_ = w.pipe.Close()
		}
		err = w.waitLocked()
	}
	if isCollision(err) {
		return blob.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("blob/s3: commit upload: %w", err)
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
	w.abortLocked()
}

// abortLocked fails the in-flight request before it has its last byte, so
// the server never commits, and waits for it to end.
func (w *writer) abortLocked() {
	w.cancel()
	if w.pipe != nil {
		_ = w.pipe.CloseWithError(errAborted)
		_ = w.waitLocked()
	}
}

var (
	_ blob.Backend = (*Backend)(nil)
	_ blob.Opener  = (*Backend)(nil)
)
