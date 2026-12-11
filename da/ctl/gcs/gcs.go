// Package gcs provides the generation-CAS control-bucket pin store.
package gcs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"cloud.google.com/go/storage"
	"github.com/sentioxyz/da-store/da/core"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Store keeps mutable pin and stored-bytes ledger records in a dedicated
// control bucket.
type Store struct {
	*core.ControlWalker
	bucket *storage.BucketHandle
}

// New binds a store to bucket using an existing shared GCS client.
func New(client *storage.Client, bucket string) (*Store, error) {
	if client == nil {
		return nil, errors.New("ctl/gcs: nil client")
	}
	if bucket == "" {
		return nil, errors.New("ctl/gcs: empty bucket")
	}
	store := &Store{bucket: client.Bucket(bucket)}
	store.ControlWalker = &core.ControlWalker{Names: store.names, Load: store.load}
	return store, nil
}

// ObjectName is the single canonical control-object name from design §2.3.
func ObjectName(key core.PinKey) string {
	return "pin/" + key.Encode()
}

func (s *Store) Load(ctx context.Context, key core.PinKey) (core.PinRecord, string, bool, error) {
	var record core.PinRecord
	version, ok, err := s.load(ctx, ObjectName(key), "pin", &record)
	if err != nil || !ok {
		return core.PinRecord{}, "", false, err
	}
	return record, version, true, nil
}

func (s *Store) Create(ctx context.Context, key core.PinKey, record core.PinRecord) (string, error) {
	return s.create(ctx, ObjectName(key), "pin", record)
}

func (s *Store) Replace(ctx context.Context, key core.PinKey, record core.PinRecord, version string) (string, error) {
	return s.replace(ctx, ObjectName(key), "pin", record, version)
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
	return s.create(ctx, core.UsageObjectName(record.IndexerID), "usage", record)
}

// ReplaceUsage replaces a writer's ledger record at version.
func (s *Store) ReplaceUsage(ctx context.Context, record core.UsageRecord, version string) (string, error) {
	return s.replace(ctx, core.UsageObjectName(record.IndexerID), "usage", record, version)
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
	return s.create(ctx, core.ObjectName(id), "object", record)
}

// ReplaceObject replaces a payload's object record at version.
func (s *Store) ReplaceObject(ctx context.Context, id core.ContentID, record core.ObjectRecord, version string) (string, error) {
	return s.replace(ctx, core.ObjectName(id), "object", record, version)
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
	return s.create(ctx, core.SweeperLeaseObjectName, "lease", lease)
}

// ReplaceSweeperLease replaces the sweeper lease at version.
func (s *Store) ReplaceSweeperLease(ctx context.Context, lease core.SweeperLease, version string) (string, error) {
	return s.replace(ctx, core.SweeperLeaseObjectName, "lease", lease, version)
}

// names hands fn the name of every object under prefix.
func (s *Store) names(ctx context.Context, prefix string, fn func(name string) error) error {
	it := s.bucket.Objects(ctx, &storage.Query{Prefix: prefix})
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("ctl/gcs: list %s: %w", prefix, err)
		}
		if err := fn(attrs.Name); err != nil {
			return err
		}
	}
}

func (s *Store) load(ctx context.Context, name, kind string, value any) (string, bool, error) {
	reader, err := s.bucket.Object(name).NewReader(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("ctl/gcs: load %s: %w", kind, err)
	}
	generation := reader.Attrs.Generation
	decodeErr := json.NewDecoder(reader).Decode(value)
	closeErr := reader.Close()
	if decodeErr != nil {
		return "", false, fmt.Errorf("ctl/gcs: decode %s: %w", kind, core.MarkCorrupt(decodeErr))
	}
	if closeErr != nil {
		return "", false, fmt.Errorf("ctl/gcs: close %s reader: %w", kind, closeErr)
	}
	return formatVersion(generation), true, nil
}

func (s *Store) create(ctx context.Context, name, kind string, value any) (string, error) {
	object := s.bucket.Object(name).If(storage.Conditions{DoesNotExist: true})
	return writeRecord(ctx, object, kind, value)
}

func (s *Store) replace(ctx context.Context, name, kind string, value any, version string) (string, error) {
	generation, err := strconv.ParseInt(version, 10, 64)
	if err != nil || generation <= 0 {
		return "", core.ErrCASConflict
	}
	object := s.bucket.Object(name).If(storage.Conditions{GenerationMatch: generation})
	return writeRecord(ctx, object, kind, value)
}

func writeRecord(ctx context.Context, object *storage.ObjectHandle, kind string, value any) (string, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("ctl/gcs: encode %s: %w", kind, err)
	}
	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	writer := object.NewWriter(writeCtx)
	if _, err := writer.Write(payload); err != nil {
		cancel()
		_ = writer.Close()
		if isPreconditionFailure(err) {
			return "", core.ErrCASConflict
		}
		return "", fmt.Errorf("ctl/gcs: write %s: %w", kind, err)
	}
	if err := writer.Close(); err != nil {
		if isPreconditionFailure(err) {
			return "", core.ErrCASConflict
		}
		return "", fmt.Errorf("ctl/gcs: commit %s: %w", kind, err)
	}
	return formatVersion(writer.Attrs().Generation), nil
}

// formatVersion renders a GCS object generation as a core.PinStore version.
func formatVersion(generation int64) string {
	return strconv.FormatInt(generation, 10)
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
	_ core.PinStore   = (*Store)(nil)
	_ core.UsageStore = (*Store)(nil)
	_ core.GCStore    = (*Store)(nil)
)
