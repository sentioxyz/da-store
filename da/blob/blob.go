// Package blob defines the dumb byte-storage seam of the payload store.
// v1 drivers: s3 (production, Cloudflare R2), gcs, fs and mem
// (dev/conformance), and the cache decorator. The interface
// deliberately has NO Delete: v1 never deletes payload bytes (design §7;
// the payload bucket's IAM has no objects.delete), and deletion machinery
// belongs to the future GC phase.
package blob

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// ID addresses one immutable payload object (content identity).
type ID struct {
	Hash   [32]byte
	Length uint64
}

// String is "<64 lowercase hex>-<decimal length>", the object-name suffix
// the storage backends use and the key of the peer cache protocol.
func (id ID) String() string {
	return hex.EncodeToString(id.Hash[:]) + "-" + strconv.FormatUint(id.Length, 10)
}

// ParseID is the inverse of ID.String; it accepts only the canonical form.
func ParseID(text string) (ID, error) {
	hashText, lengthText, found := strings.Cut(text, "-")
	var id ID
	if !found || len(hashText) != hex.EncodedLen(len(id.Hash)) || strings.ToLower(hashText) != hashText {
		return ID{}, fmt.Errorf("blob: malformed id %q", text)
	}
	if _, err := hex.Decode(id.Hash[:], []byte(hashText)); err != nil {
		return ID{}, fmt.Errorf("blob: malformed id %q", text)
	}
	length, err := strconv.ParseUint(lengthText, 10, 64)
	if err != nil || strconv.FormatUint(length, 10) != lengthText {
		return ID{}, fmt.Errorf("blob: malformed id %q", text)
	}
	id.Length = length
	return id, nil
}

// Info is a Stat result. Size is the stored object's byte length; callers
// gate dedupe on Exists && Size == declared length (review finding R5-H5).
type Info struct {
	Exists bool
	Size   int64
}

// Writer streams one payload upload. Bytes become visible only on a
// successful Commit (create-if-not-exists precondition); Abort discards the
// upload with no visible object. ErrAlreadyExists from Commit is the
// concurrent-winner signal: the caller drains, verifies, then re-Stats the
// winner through the same final gate as dedupe (review finding R5-M3).
type Writer interface {
	io.Writer
	Commit(ctx context.Context) error
	Abort()
}

// Backend stores immutable payload bytes. Implementations must be safe for
// concurrent use across goroutines AND across service replicas.
type Backend interface {
	NewWriter(ctx context.Context, id ID) (Writer, error)
	// NewRangeReader serves [offset, offset+length) of the object;
	// length < 0 means to EOF. Callers pre-validate offsets against the
	// declared length from the ref, so implementations may treat
	// out-of-range as an internal error.
	NewRangeReader(ctx context.Context, id ID, offset, length int64) (io.ReadCloser, error)
	Stat(ctx context.Context, id ID) (Info, error)
}

// Opener is implemented by backends that can open a range and learn the
// object's size in one round trip. A missing object is Info{Exists: false}
// with a nil reader and a nil error; an existing one carries the stored
// object's total byte length in Info.Size and a non-nil reader for
// [offset, offset+length) (length < 0 means to EOF). Callers keep offset
// inside the object's declared length.
type Opener interface {
	Open(ctx context.Context, id ID, offset, length int64) (io.ReadCloser, Info, error)
}

// Open opens a range of id with Opener when backend implements it, and
// otherwise with Stat followed by NewRangeReader (two round trips).
func Open(ctx context.Context, backend Backend, id ID, offset, length int64) (io.ReadCloser, Info, error) {
	if opener, ok := backend.(Opener); ok {
		return opener.Open(ctx, id, offset, length)
	}
	info, err := backend.Stat(ctx, id)
	if err != nil || !info.Exists {
		return nil, info, err
	}
	reader, err := backend.NewRangeReader(ctx, id, offset, length)
	if err != nil {
		return nil, Info{}, err
	}
	return reader, info, nil
}

// ErrAlreadyExists is returned by Writer.Commit when the object was created
// concurrently by another writer (this replica or another).
var ErrAlreadyExists = errAlreadyExists{}

type errAlreadyExists struct{}

func (errAlreadyExists) Error() string { return "blob: object already exists" }
