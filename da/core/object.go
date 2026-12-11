package core

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// ObjectRecord is the control-store record of one payload object, kept so a
// later sweep can tell which writer is charged for it and when it was last
// put. Owner is a pointer because indexer 0 is a real indexer: nil means
// "no owner recorded", 0 means indexer 0.
type ObjectRecord struct {
	Owner        *uint64 `json:"owner,omitempty"`
	OwnerSinceMS int64   `json:"owner_since_ms"`
	LastPutMS    int64   `json:"last_put_ms"`
}

const objectPrefix = "obj/"

// ObjectName is the control-object name of a payload's object record:
// "obj/" + lowercase hex SHA-256 + ":" + decimal length.
func ObjectName(id ContentID) string {
	return objectPrefix + strings.TrimPrefix(MintRef(id), "da1:sha256:")
}

// ParseObjectName is the inverse of ObjectName. A name ObjectName could not
// have produced reports ok=false.
func ParseObjectName(name string) (ContentID, bool) {
	rest, found := strings.CutPrefix(name, objectPrefix)
	if !found {
		return ContentID{}, false
	}
	return ParseRef("da1:sha256:" + rest)
}

// LeaseExpired reports whether a put recorded at lastPutMS under a lease of
// leaseMS milliseconds, plus a safety grace, is over at nowMS.
func LeaseExpired(lastPutMS, nowMS int64, leaseMS uint64, grace time.Duration) bool {
	return nowMS >= lastPutMS+int64(leaseMS)+grace.Milliseconds()
}

// ObjectStore is the CAS seam of object records, with the same version
// semantics as PinStore, including ErrCASConflict.
type ObjectStore interface {
	LoadObject(ctx context.Context, id ContentID) (record ObjectRecord, version string, ok bool, err error)
	CreateObject(ctx context.Context, id ContentID, record ObjectRecord) (version string, err error)
	ReplaceObject(ctx context.Context, id ContentID, record ObjectRecord, version string) (newVersion string, err error)
}

// ErrCorruptRecord marks a control record whose body could not be decoded.
// Store load functions wrap it into their decode errors so ControlWalker can
// tell a bad body from an I/O or auth failure.
var ErrCorruptRecord = errors.New("control record body does not decode")

// MarkCorrupt wraps a JSON decode error with ErrCorruptRecord when the
// error is about the body's content (a syntax or type error, or an empty
// body). A read failure mid-body is returned as is, so a transient I/O error
// is never mistaken for corruption and skipped.
func MarkCorrupt(err error) error {
	var syntax *json.SyntaxError
	var typ *json.UnmarshalTypeError
	if errors.As(err, &syntax) || errors.As(err, &typ) || errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: %w", ErrCorruptRecord, err)
	}
	return err
}

// ControlLister enumerates the control store's records by prefix. Each
// record is listed and then loaded; one that disappears in between is
// skipped, and so is one whose body does not decode (ErrCorruptRecord), so a
// single corrupt record cannot fail every listing. Order is unspecified for
// callers but each record is visited once.
type ControlLister interface {
	ListPinRecords(ctx context.Context, fn func(PinRecord) error) error
	ListObjectRecords(ctx context.Context, fn func(ContentID, ObjectRecord) error) error
	ListUsageRecords(ctx context.Context, fn func(UsageRecord) error) error
}

// SweeperLease is the single record that serializes sweepers: the holder
// and the time its claim runs out.
type SweeperLease struct {
	Holder    string `json:"holder"`
	ExpiresMS int64  `json:"expires_ms"`
}

// SweeperLeaseObjectName is the control-object name of the sweeper lease.
const SweeperLeaseObjectName = "gc/sweeper"

// SweeperLeaseStore is the CAS seam of the sweeper lease, with the same
// version semantics as PinStore.
type SweeperLeaseStore interface {
	LoadSweeperLease(ctx context.Context) (lease SweeperLease, version string, ok bool, err error)
	CreateSweeperLease(ctx context.Context, lease SweeperLease) (version string, err error)
	ReplaceSweeperLease(ctx context.Context, lease SweeperLease, version string) (newVersion string, err error)
}

// GCStore is everything the sweeper needs from the control store.
type GCStore interface {
	ObjectStore
	ControlLister
	SweeperLeaseStore
	UsageStore
}

// ControlWalker implements ControlLister over a bucket that can list object
// names under a prefix and load one JSON record by name. Stores embed it.
type ControlWalker struct {
	// Names calls fn for each object name under prefix; name includes the
	// prefix and excludes any store-level key prefix.
	Names func(ctx context.Context, prefix string, fn func(name string) error) error
	// Load decodes the JSON record at name into value. A body that does not
	// decode must yield an error wrapping ErrCorruptRecord (see MarkCorrupt).
	Load    func(ctx context.Context, name, kind string, value any) (version string, ok bool, err error)
	skipped atomic.Uint64
	corrupt atomic.Uint64
}

// SkippedNames is the number of listed names that did not parse and were
// skipped.
func (w *ControlWalker) SkippedNames() uint64 { return w.skipped.Load() }

// CorruptRecords is the number of records under a valid name whose body did
// not decode and were skipped. It is separate from SkippedNames: a junk name
// is foreign data, a corrupt body under a valid name is damage worth paging
// on.
func (w *ControlWalker) CorruptRecords() uint64 { return w.corrupt.Load() }

// load runs Load and reports whether the caller should visit the record. A
// vanished or corrupt record is skipped; every other error propagates.
func (w *ControlWalker) load(ctx context.Context, name, kind string, value any) (bool, error) {
	_, ok, err := w.Load(ctx, name, kind, value)
	if errors.Is(err, ErrCorruptRecord) {
		w.corrupt.Add(1)
		return false, nil
	}
	return ok && err == nil, err
}

func (w *ControlWalker) ListPinRecords(ctx context.Context, fn func(PinRecord) error) error {
	return w.Names(ctx, pinPrefix, func(name string) error {
		if !validPinObjectName(name) {
			w.skipped.Add(1)
			return nil
		}
		var record PinRecord
		if ok, err := w.load(ctx, name, "pin", &record); err != nil || !ok {
			return err
		}
		return fn(record)
	})
}

func (w *ControlWalker) ListObjectRecords(ctx context.Context, fn func(ContentID, ObjectRecord) error) error {
	return w.Names(ctx, objectPrefix, func(name string) error {
		id, ok := ParseObjectName(name)
		if !ok {
			w.skipped.Add(1)
			return nil
		}
		var record ObjectRecord
		if ok, err := w.load(ctx, name, "object", &record); err != nil || !ok {
			return err
		}
		return fn(id, record)
	})
}

func (w *ControlWalker) ListUsageRecords(ctx context.Context, fn func(UsageRecord) error) error {
	return w.Names(ctx, usagePrefix, func(name string) error {
		if _, ok := parseUsageObjectName(name); !ok {
			w.skipped.Add(1)
			return nil
		}
		var record UsageRecord
		if ok, err := w.load(ctx, name, "usage", &record); err != nil || !ok {
			return err
		}
		return fn(record)
	})
}

const (
	usagePrefix = "usage/"
	pinPrefix   = "pin/"
)

// validPinObjectName reports whether name is "pin/" plus a PinKey.Encode
// result: canonical base64url of holder-length, holder, purpose,
// scope-length, scope with the lengths matching the payload.
func validPinObjectName(name string) bool {
	rest, found := strings.CutPrefix(name, pinPrefix)
	if !found {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(rest)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != rest || len(raw) < 12 {
		return false
	}
	holder := uint64(binary.BigEndian.Uint32(raw))
	if uint64(len(raw)) < 12+holder {
		return false
	}
	scope := uint64(binary.BigEndian.Uint32(raw[8+holder:]))
	return uint64(len(raw)) == 12+holder+scope
}

// SnapshotPrefixes are the control records a snapshot carries. Leases, the
// archive outbox and the archived markers are left out: they are rebuilt.
func SnapshotPrefixes() []string { return []string{pinPrefix, objectPrefix, usagePrefix} }

// ValidSnapshotName reports whether name is a canonical record name under
// one of SnapshotPrefixes.
func ValidSnapshotName(name string) bool {
	if validPinObjectName(name) {
		return true
	}
	if _, ok := ParseObjectName(name); ok {
		return true
	}
	_, ok := parseUsageObjectName(name)
	return ok
}

func parseUsageObjectName(name string) (uint64, bool) {
	rest, found := strings.CutPrefix(name, usagePrefix)
	if !found {
		return 0, false
	}
	id, err := strconv.ParseUint(rest, 10, 64)
	if err != nil || strconv.FormatUint(id, 10) != rest {
		return 0, false
	}
	return id, true
}
