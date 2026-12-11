// Package s3 provides the ETag-CAS control-bucket pin store over the S3
// protocol (Cloudflare R2 in production, MinIO in tests).
package s3

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/s3client"
	"golang.org/x/sync/errgroup"
)

// Store keeps mutable pin and stored-bytes ledger records in a dedicated
// control bucket. A record's
// version is its object's ETag, used verbatim as If-Match.
type Store struct {
	*core.ControlWalker
	client *s3.Client
	bucket string
	prefix string
}

// Option configures a Store.
type Option func(*Store)

// WithKeyPrefix prepends prefix to every object key (tests only).
func WithKeyPrefix(prefix string) Option {
	return func(s *Store) { s.prefix = prefix }
}

// New binds a store to bucket using an existing shared S3 client.
func New(client *s3.Client, bucket string, options ...Option) (*Store, error) {
	if client == nil {
		return nil, errors.New("ctl/s3: nil client")
	}
	if bucket == "" {
		return nil, errors.New("ctl/s3: empty bucket")
	}
	store := &Store{client: client, bucket: bucket}
	for _, option := range options {
		option(store)
	}
	store.ControlWalker = &core.ControlWalker{Names: store.names, Load: store.load}
	return store, nil
}

// ObjectName is the canonical control-object name, without any key prefix;
// it matches the GCS store.
func ObjectName(key core.PinKey) string {
	return "pin/" + key.Encode()
}

func (s *Store) key(name string) string { return s.prefix + name }

func (s *Store) Load(ctx context.Context, key core.PinKey) (core.PinRecord, string, bool, error) {
	var record core.PinRecord
	version, ok, err := s.load(ctx, ObjectName(key), "pin", &record)
	if err != nil || !ok {
		return core.PinRecord{}, "", false, err
	}
	return record, version, true, nil
}

func (s *Store) Create(ctx context.Context, key core.PinKey, record core.PinRecord) (string, error) {
	return s.write(ctx, ObjectName(key), "pin", record, func(input *s3.PutObjectInput) { input.IfNoneMatch = aws.String("*") })
}

func (s *Store) Replace(ctx context.Context, key core.PinKey, record core.PinRecord, version string) (string, error) {
	if version == "" {
		return "", core.ErrCASConflict
	}
	return s.write(ctx, ObjectName(key), "pin", record, func(input *s3.PutObjectInput) { input.IfMatch = aws.String(version) })
}

// LoadUsage reads a writer's stored-bytes ledger record.
func (s *Store) LoadUsage(ctx context.Context, indexerID uint64) (core.UsageRecord, string, bool, error) {
	var record core.UsageRecord
	version, ok, err := s.load(ctx, core.UsageObjectName(indexerID), "usage", &record)
	if err != nil || !ok {
		return core.UsageRecord{}, "", false, err
	}
	return record, version, true, nil
}

// CreateUsage creates a writer's ledger record if it does not exist.
func (s *Store) CreateUsage(ctx context.Context, record core.UsageRecord) (string, error) {
	return s.write(ctx, core.UsageObjectName(record.IndexerID), "usage", record, func(input *s3.PutObjectInput) { input.IfNoneMatch = aws.String("*") })
}

// ReplaceUsage replaces a writer's ledger record at version.
func (s *Store) ReplaceUsage(ctx context.Context, record core.UsageRecord, version string) (string, error) {
	if version == "" {
		return "", core.ErrCASConflict
	}
	return s.write(ctx, core.UsageObjectName(record.IndexerID), "usage", record, func(input *s3.PutObjectInput) { input.IfMatch = aws.String(version) })
}

// LoadObject reads a payload's object record.
func (s *Store) LoadObject(ctx context.Context, id core.ContentID) (core.ObjectRecord, string, bool, error) {
	var record core.ObjectRecord
	version, ok, err := s.load(ctx, core.ObjectName(id), "object", &record)
	if err != nil || !ok {
		return core.ObjectRecord{}, "", false, err
	}
	return record, version, true, nil
}

// CreateObject creates a payload's object record if it does not exist.
func (s *Store) CreateObject(ctx context.Context, id core.ContentID, record core.ObjectRecord) (string, error) {
	return s.write(ctx, core.ObjectName(id), "object", record, func(input *s3.PutObjectInput) { input.IfNoneMatch = aws.String("*") })
}

// ReplaceObject replaces a payload's object record at version.
func (s *Store) ReplaceObject(ctx context.Context, id core.ContentID, record core.ObjectRecord, version string) (string, error) {
	if version == "" {
		return "", core.ErrCASConflict
	}
	return s.write(ctx, core.ObjectName(id), "object", record, func(input *s3.PutObjectInput) { input.IfMatch = aws.String(version) })
}

// LoadSweeperLease reads the sweeper lease.
func (s *Store) LoadSweeperLease(ctx context.Context) (core.SweeperLease, string, bool, error) {
	var lease core.SweeperLease
	version, ok, err := s.load(ctx, core.SweeperLeaseObjectName, "lease", &lease)
	if err != nil || !ok {
		return core.SweeperLease{}, "", false, err
	}
	return lease, version, true, nil
}

// CreateSweeperLease creates the sweeper lease if it does not exist.
func (s *Store) CreateSweeperLease(ctx context.Context, lease core.SweeperLease) (string, error) {
	return s.write(ctx, core.SweeperLeaseObjectName, "lease", lease, func(input *s3.PutObjectInput) { input.IfNoneMatch = aws.String("*") })
}

// ReplaceSweeperLease replaces the sweeper lease at version.
func (s *Store) ReplaceSweeperLease(ctx context.Context, lease core.SweeperLease, version string) (string, error) {
	if version == "" {
		return "", core.ErrCASConflict
	}
	return s.write(ctx, core.SweeperLeaseObjectName, "lease", lease, func(input *s3.PutObjectInput) { input.IfMatch = aws.String(version) })
}

// EnqueueArchive creates id's archive outbox entry unless one exists.
func (s *Store) EnqueueArchive(ctx context.Context, id core.ContentID, entry core.ArchiveEntry) error {
	_, err := s.write(ctx, core.ArchiveEntryName(id), "archive entry", entry, func(input *s3.PutObjectInput) { input.IfNoneMatch = aws.String("*") })
	if errors.Is(err, core.ErrCASConflict) {
		return nil
	}
	return err
}

// ListArchiveQueue visits every archive outbox entry. An entry whose body
// does not decode is still visited, with a zero QueuedMS: its name alone
// says which payload needs archiving.
func (s *Store) ListArchiveQueue(ctx context.Context, fn func(core.ContentID, core.ArchiveEntry) error) error {
	return s.names(ctx, core.ArchiveQueuePrefix, func(name string) error {
		id, ok := core.ParseArchiveEntryName(name)
		if !ok {
			return nil
		}
		var entry core.ArchiveEntry
		_, found, err := s.load(ctx, name, "archive entry", &entry)
		if errors.Is(err, core.ErrCorruptRecord) {
			return fn(id, core.ArchiveEntry{})
		}
		if err != nil {
			return err
		}
		if !found {
			return nil
		}
		return fn(id, entry)
	})
}

// DeleteArchiveEntry removes id's archive outbox entry. This is the only
// delete the control store makes; S3 answers a delete of a missing key
// with success.
func (s *Store) DeleteArchiveEntry(ctx context.Context, id core.ContentID) error {
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.key(core.ArchiveEntryName(id)))})
	if err != nil && !s3client.IsNotFound(err) {
		return fmt.Errorf("ctl/s3: delete archive entry: %w", err)
	}
	return nil
}

// MarkArchived creates id's archived marker unless one exists.
func (s *Store) MarkArchived(ctx context.Context, id core.ContentID, marker core.ArchivedMarker) error {
	_, err := s.write(ctx, core.ArchivedMarkerName(id), "archived marker", marker, func(input *s3.PutObjectInput) { input.IfNoneMatch = aws.String("*") })
	if errors.Is(err, core.ErrCASConflict) {
		return nil
	}
	return err
}

// IsArchived reports whether id has an archived marker; a corrupt marker
// counts as absent, so the payload is queued again rather than skipped.
func (s *Store) IsArchived(ctx context.Context, id core.ContentID) (bool, error) {
	var marker core.ArchivedMarker
	_, ok, err := s.load(ctx, core.ArchivedMarkerName(id), "archived marker", &marker)
	if errors.Is(err, core.ErrCorruptRecord) {
		return false, nil
	}
	return ok, err
}

// LoadArchiverLease reads the archiver lease.
func (s *Store) LoadArchiverLease(ctx context.Context) (core.SweeperLease, string, bool, error) {
	var lease core.SweeperLease
	version, ok, err := s.load(ctx, core.ArchiverLeaseObjectName, "archiver lease", &lease)
	if err != nil || !ok {
		return core.SweeperLease{}, "", false, err
	}
	return lease, version, true, nil
}

// CreateArchiverLease creates the archiver lease if it does not exist.
func (s *Store) CreateArchiverLease(ctx context.Context, lease core.SweeperLease) (string, error) {
	return s.write(ctx, core.ArchiverLeaseObjectName, "archiver lease", lease, func(input *s3.PutObjectInput) { input.IfNoneMatch = aws.String("*") })
}

// ReplaceArchiverLease replaces the archiver lease at version.
func (s *Store) ReplaceArchiverLease(ctx context.Context, lease core.SweeperLease, version string) (string, error) {
	if version == "" {
		return "", core.ErrCASConflict
	}
	return s.write(ctx, core.ArchiverLeaseObjectName, "archiver lease", lease, func(input *s3.PutObjectInput) { input.IfMatch = aws.String(version) })
}

// ListRecordNames calls fn for each record name under prefix.
func (s *Store) ListRecordNames(ctx context.Context, prefix string, fn func(name string) error) error {
	return s.names(ctx, prefix, fn)
}

// DumpRecords hands fn the name and stored body of every record under
// prefix, reading up to concurrency bodies at once. Calls to fn are serial
// and in no particular order. Records written during the dump may or may
// not be seen; each body is one complete revision.
func (s *Store) DumpRecords(ctx context.Context, prefix string, concurrency int, fn func(name string, body []byte) error) error {
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(max(concurrency, 1))
	var mu sync.Mutex
	listErr := s.names(groupCtx, prefix, func(name string) error {
		group.Go(func() error {
			output, err := s.client.GetObject(groupCtx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.key(name))})
			if s3client.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("ctl/s3: dump %s: %w", name, err)
			}
			body, err := io.ReadAll(output.Body)
			_ = output.Body.Close()
			if err != nil {
				return fmt.Errorf("ctl/s3: dump %s: %w", name, err)
			}
			mu.Lock()
			defer mu.Unlock()
			return fn(name, body)
		})
		return groupCtx.Err()
	})
	// A failed read cancels the listing, so its error is the cause.
	if err := group.Wait(); err != nil {
		return err
	}
	return listErr
}

// CreateRecord stores body under name unless the record exists, and reports
// whether it did. It never overwrites.
func (s *Store) CreateRecord(ctx context.Context, name string, body []byte) (created bool, err error) {
	_, err = s.write(ctx, name, "record", json.RawMessage(body), func(input *s3.PutObjectInput) { input.IfNoneMatch = aws.String("*") })
	if errors.Is(err, core.ErrCASConflict) {
		return false, nil
	}
	return err == nil, err
}

// names pages through the keys under prefix, handing fn each name with the
// store's key prefix stripped.
func (s *Store) names(ctx context.Context, prefix string, fn func(name string) error) error {
	pager := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(s.key(prefix))})
	for pager.HasMorePages() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("ctl/s3: list %s: %w", prefix, err)
		}
		for _, object := range page.Contents {
			if err := fn(strings.TrimPrefix(aws.ToString(object.Key), s.prefix)); err != nil {
				return err
			}
		}
	}
	return nil
}

// load decodes the JSON object name into value and returns its ETag.
func (s *Store) load(ctx context.Context, name, kind string, value any) (string, bool, error) {
	output, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.key(name))})
	if s3client.IsNotFound(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("ctl/s3: load %s: %w", kind, err)
	}
	// Body and ETag come from one response, so the pair is consistent.
	version := aws.ToString(output.ETag)
	decodeErr := json.NewDecoder(output.Body).Decode(value)
	closeErr := output.Body.Close()
	if decodeErr != nil {
		return "", false, fmt.Errorf("ctl/s3: decode %s: %w", kind, core.MarkCorrupt(decodeErr))
	}
	if closeErr != nil {
		return "", false, fmt.Errorf("ctl/s3: close %s reader: %w", kind, closeErr)
	}
	if version == "" {
		return "", false, fmt.Errorf("ctl/s3: load %s: response has no ETag", kind)
	}
	return version, true, nil
}

// write stores value under a precondition. The body is a bytes.Reader, so
// the SDK may retry; a retry after a lost success answers 412, which the
// core treats as a conflict and resolves by reloading.
func (s *Store) write(ctx context.Context, name, kind string, value any, condition func(*s3.PutObjectInput)) (string, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("ctl/s3: encode %s: %w", kind, err)
	}
	input := &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.key(name)),
		Body:          bytes.NewReader(payload),
		ContentLength: aws.Int64(int64(len(payload))),
		ContentType:   aws.String("application/json"),
	}
	condition(input)
	output, err := s.client.PutObject(ctx, input)
	// If-Match on a key that no longer exists answers 404 NoSuchKey on S3
	// rather than 412: the caller's version is gone, which is a conflict.
	if s3client.IsPreconditionFailed(err) || (input.IfMatch != nil && s3client.IsNotFound(err)) {
		return "", core.ErrCASConflict
	}
	if err != nil {
		return "", fmt.Errorf("ctl/s3: write %s: %w", kind, err)
	}
	version := aws.ToString(output.ETag)
	if version == "" {
		return "", fmt.Errorf("ctl/s3: write %s: response has no ETag", kind)
	}
	return version, nil
}

var (
	_ core.PinStore     = (*Store)(nil)
	_ core.UsageStore   = (*Store)(nil)
	_ core.GCStore      = (*Store)(nil)
	_ core.ArchiveStore = (*Store)(nil)
)
