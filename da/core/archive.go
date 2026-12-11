package core

import (
	"context"
	"strings"
)

// ArchiveEntry is the archive outbox record of one payload. While it
// exists, the payload is committed in the primary tier but not yet
// confirmed in the archive tier. The archiver deletes it once the payload
// is confirmed there.
type ArchiveEntry struct {
	QueuedMS int64 `json:"queued_ms"`
}

const archiveQueuePrefix = "arcq/"

// ArchiveQueuePrefix is the control-object prefix of the archive outbox.
const ArchiveQueuePrefix = archiveQueuePrefix

const archivedPrefix = "arcd/"

// ArchivedMarker records that a payload is confirmed in the archive tier.
// It is written once, after the copy, and never deleted, so a later dedupe
// put of an archived payload does not queue it again.
type ArchivedMarker struct {
	ArchivedMS int64 `json:"archived_ms"`
}

// ArchivedMarkerName is the control-object name of a payload's archived
// marker: "arcd/" + lowercase hex SHA-256 + ":" + decimal length.
func ArchivedMarkerName(id ContentID) string {
	return archivedPrefix + strings.TrimPrefix(MintRef(id), "da1:sha256:")
}

// ArchiverLeaseObjectName is the control-object name of the archiver lease.
// The lease has the same shape and CAS rules as the sweeper lease.
const ArchiverLeaseObjectName = "arc/lease"

// ArchiveEntryName is the control-object name of a payload's outbox entry:
// "arcq/" + lowercase hex SHA-256 + ":" + decimal length.
func ArchiveEntryName(id ContentID) string {
	return archiveQueuePrefix + strings.TrimPrefix(MintRef(id), "da1:sha256:")
}

// ParseArchiveEntryName is the inverse of ArchiveEntryName. A name
// ArchiveEntryName could not have produced reports ok=false.
func ParseArchiveEntryName(name string) (ContentID, bool) {
	rest, found := strings.CutPrefix(name, archiveQueuePrefix)
	if !found {
		return ContentID{}, false
	}
	return ParseRef("da1:sha256:" + rest)
}

// ArchiveQueueStore is the archive outbox. Unlike every other control
// record, entries are deleted: an entry exists only until its payload is in
// the archive tier, so listing is O(pending).
type ArchiveQueueStore interface {
	// EnqueueArchive creates id's entry unless one exists; an existing
	// entry is success, and it keeps its original QueuedMS.
	EnqueueArchive(ctx context.Context, id ContentID, entry ArchiveEntry) error
	// ListArchiveQueue visits every entry once, in unspecified order.
	// Entries deleted during the listing may or may not be visited.
	ListArchiveQueue(ctx context.Context, fn func(ContentID, ArchiveEntry) error) error
	// DeleteArchiveEntry removes id's entry; a missing entry is success.
	DeleteArchiveEntry(ctx context.Context, id ContentID) error
	// MarkArchived creates id's archived marker unless one exists; an
	// existing marker is success.
	MarkArchived(ctx context.Context, id ContentID, marker ArchivedMarker) error
	// IsArchived reports whether id has an archived marker. A marker whose
	// body does not decode counts as absent.
	IsArchived(ctx context.Context, id ContentID) (bool, error)
}

// ArchiverLeaseStore is the CAS seam of the archiver lease, with the same
// version semantics as PinStore.
type ArchiverLeaseStore interface {
	LoadArchiverLease(ctx context.Context) (lease SweeperLease, version string, ok bool, err error)
	CreateArchiverLease(ctx context.Context, lease SweeperLease) (version string, err error)
	ReplaceArchiverLease(ctx context.Context, lease SweeperLease, version string) (newVersion string, err error)
}

// ArchiveStore is everything the archiver needs from the control store.
type ArchiveStore interface {
	ArchiveQueueStore
	ArchiverLeaseStore
}

// ArchiveQueue is what the put path needs: queue a committed payload for
// archive before the put is acknowledged. deduplicated reports a put that
// found the payload already stored; the queue may skip a payload it knows
// is archived.
type ArchiveQueue interface {
	Enqueue(ctx context.Context, id ContentID, deduplicated bool) error
}

// ArchiveSync copies payloads to the archive tier and returns only when
// every one of them is confirmed there. The pin path calls it for the
// purposes that must be archived before they are acknowledged.
type ArchiveSync func(ctx context.Context, ids []ContentID) error
