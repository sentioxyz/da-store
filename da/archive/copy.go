// Package archive copies payloads from the primary tier to the archive tier
// (tiered-storage design §5.3, §5.4): the Copier moves one verified payload,
// and the Archiver drains the archive outbox under a lease.
package archive

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/core"
)

// Result is the outcome of one copy, and the result label of
// da_store_archive_copied_total.
type Result string

const (
	// ResultCopied: the payload was written to the destination.
	ResultCopied Result = "copied"
	// ResultPresent: the destination already had the payload with the right
	// length.
	ResultPresent Result = "present"
	// ResultVerifyFailed: the source's bytes do not match the content id.
	// Nothing was committed to the destination. This is damage.
	ResultVerifyFailed Result = "verify_failed"
	// ResultMissing: the source does not have the payload.
	ResultMissing Result = "missing"
	// ResultError: a backend failed; the copy can be retried.
	ResultError Result = "error"
)

// ErrVerifyFailed reports source bytes that do not match their id.
var ErrVerifyFailed = errors.New("archive: source payload does not match its content id")

// ErrMissing reports a payload absent from the source.
var ErrMissing = errors.New("archive: payload missing from the source")

// Copier copies payloads from Source to Dest: from the primary tier to the
// archive tier when archiving, the other way for a backfill.
type Copier struct {
	Source blob.Backend
	Dest   blob.Backend
}

// Copy makes id present in Dest. It returns nil with
// ResultCopied or ResultPresent once Dest holds the payload
// with the right length, and an error otherwise.
//
// The bytes are hashed while they stream into Dest's writer, and Commit
// runs only after the hash and length match. The writer's contract is that nothing becomes visible before Commit (for
// blob/s3, the last byte is held back until then), so a bad or truncated
// read is never committed.
func (c Copier) Copy(ctx context.Context, id core.ContentID) (Result, error) {
	blobID := blob.ID{Hash: id.Hash, Length: id.Length}
	if present, err := c.present(ctx, blobID); err != nil || present {
		if err != nil {
			return ResultError, err
		}
		return ResultPresent, nil
	}

	reader, info, err := blob.Open(ctx, c.Source, blobID, 0, -1)
	if err != nil {
		return ResultError, fmt.Errorf("archive: open source payload: %w", err)
	}
	if !info.Exists {
		return ResultMissing, ErrMissing
	}
	defer reader.Close()
	if info.Size < 0 || uint64(info.Size) != id.Length {
		return ResultVerifyFailed, fmt.Errorf("%w: stored size %d, id length %d", ErrVerifyFailed, info.Size, id.Length)
	}

	writer, err := c.Dest.NewWriter(ctx, blobID)
	if err != nil {
		return ResultError, fmt.Errorf("archive: start upload: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			writer.Abort()
		}
	}()

	hasher := sha256.New()
	// Read at most one byte past the declared length so an over-long
	// object is caught without reading it all.
	copied, err := io.Copy(io.MultiWriter(writer, hasher), io.LimitReader(reader, int64(id.Length)+1))
	if err != nil {
		return ResultError, fmt.Errorf("archive: copy payload: %w", err)
	}
	if uint64(copied) != id.Length || [32]byte(hasher.Sum(nil)) != id.Hash {
		return ResultVerifyFailed, fmt.Errorf("%w: read %d bytes", ErrVerifyFailed, copied)
	}
	if err := writer.Commit(ctx); err != nil {
		if !errors.Is(err, blob.ErrAlreadyExists) {
			return ResultError, fmt.Errorf("archive: commit payload: %w", err)
		}
		committed = true
		// A concurrent writer won; the result counts only if its object has
		// the right length, the same gate as the put path's final stat.
		present, err := c.present(ctx, blobID)
		if err != nil {
			return ResultError, err
		}
		if !present {
			return ResultError, errors.New("archive: copied payload failed its final availability gate")
		}
		return ResultPresent, nil
	}
	committed = true
	return ResultCopied, nil
}

func (c Copier) present(ctx context.Context, id blob.ID) (bool, error) {
	info, err := c.Dest.Stat(ctx, id)
	if err != nil {
		return false, fmt.Errorf("archive: stat destination payload: %w", err)
	}
	if !info.Exists {
		return false, nil
	}
	if info.Size < 0 || uint64(info.Size) != id.Length {
		return false, fmt.Errorf("archive: destination payload has size %d, want %d", info.Size, id.Length)
	}
	return true, nil
}
