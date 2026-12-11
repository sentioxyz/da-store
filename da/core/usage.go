package core

import (
	"context"
	"strconv"
)

// UsageRecord is one writer's stored-bytes ledger entry in the control
// store: the payload bytes and objects the writer stored first. Content is
// deduplicated, so a payload is charged once, to the writer whose upload
// committed it; later puts of the same content cost nothing. Payload bytes
// are never deleted: with GC on, each sweep overwrites the totals with the
// owner's live objects as of its cutoff (see the GC fields below and package
// usage); with GC off the totals only grow.
type UsageRecord struct {
	IndexerID   uint64 `json:"indexer_id"`
	StoredBytes uint64 `json:"stored_bytes"`
	Objects     uint64 `json:"objects"`
	UpdatedMS   int64  `json:"updated_ms"`

	// GC bookkeeping, all zero (and omitted) until a sweep touches the
	// record. CutoffMS is the last applied sweep cutoff and PendingCutoffMS
	// one that is announced but not yet applied; the two Delta fields count
	// what the writer stored after the cutoff.
	CutoffMS                int64  `json:"cutoff_ms,omitempty"`
	PendingCutoffMS         int64  `json:"pending_cutoff_ms,omitempty"`
	DeltaAfterCutoffBytes   uint64 `json:"delta_after_cutoff_bytes,omitempty"`
	DeltaAfterCutoffObjects uint64 `json:"delta_after_cutoff_objects,omitempty"`
}

// UsageStore is the CAS seam of the stored-bytes ledger, with the same
// version semantics as PinStore: an opaque non-empty token handed back to
// ReplaceUsage, and ErrCASConflict when CreateUsage finds the record or
// ReplaceUsage finds another version.
type UsageStore interface {
	LoadUsage(ctx context.Context, indexerID uint64) (record UsageRecord, version string, ok bool, err error)
	CreateUsage(ctx context.Context, record UsageRecord) (version string, err error)
	ReplaceUsage(ctx context.Context, record UsageRecord, version string) (newVersion string, err error)
}

// UsageObjectName is the control-object name of a writer's ledger record.
// It shares the control bucket with pins, under its own prefix.
func UsageObjectName(indexerID uint64) string {
	return usagePrefix + strconv.FormatUint(indexerID, 10)
}
