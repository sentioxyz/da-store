// Package mem provides an in-process CAS pin store for tests and local use.
package mem

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/sentioxyz/da-store/da/core"
)

type entry struct {
	record  core.PinRecord
	version string
}

// Store keeps pin and stored-bytes ledger records in memory. Versions are a store-wide
// counter rendered in decimal, so every write yields a fresh version.
type Store struct {
	mu      sync.RWMutex
	records map[string]entry
	usage   map[uint64]usageEntry
	objects map[string]objectEntry // keyed by core.ObjectName
	lease   *leaseEntry
	counter int64
	// archive outbox entries, keyed by core.ArchiveEntryName.
	archiveQueue map[string]archiveQueueEntry
	archived     map[string]core.ArchivedMarker
	archiveLease *leaseEntry
}

type archiveQueueEntry struct {
	id    core.ContentID
	entry core.ArchiveEntry
}

type objectEntry struct {
	id      core.ContentID
	record  core.ObjectRecord
	version string
}

type leaseEntry struct {
	lease   core.SweeperLease
	version string
}

type usageEntry struct {
	record  core.UsageRecord
	version string
}

// New constructs an empty pin store.
func New() *Store {
	return &Store{records: make(map[string]entry), usage: make(map[uint64]usageEntry), objects: make(map[string]objectEntry), archiveQueue: make(map[string]archiveQueueEntry), archived: make(map[string]core.ArchivedMarker)}
}

func (s *Store) Load(ctx context.Context, key core.PinKey) (core.PinRecord, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return core.PinRecord{}, "", false, err
	}
	s.mu.RLock()
	value, ok := s.records[key.Encode()]
	s.mu.RUnlock()
	if !ok {
		return core.PinRecord{}, "", false, nil
	}
	return cloneRecord(value.record), value.version, true, nil
}

func (s *Store) Create(ctx context.Context, key core.PinKey, record core.PinRecord) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	name := key.Encode()
	if _, ok := s.records[name]; ok {
		return "", core.ErrCASConflict
	}
	return s.storeLocked(name, record), nil
}

func (s *Store) Replace(ctx context.Context, key core.PinKey, record core.PinRecord, version string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	name := key.Encode()
	current, ok := s.records[name]
	if !ok || version == "" || current.version != version {
		return "", core.ErrCASConflict
	}
	return s.storeLocked(name, record), nil
}

func (s *Store) storeLocked(name string, record core.PinRecord) string {
	s.counter++
	version := strconv.FormatInt(s.counter, 10)
	s.records[name] = entry{record: cloneRecord(record), version: version}
	return version
}

// LoadUsage reads a writer's stored-bytes ledger record.
func (s *Store) LoadUsage(ctx context.Context, indexerID uint64) (core.UsageRecord, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return core.UsageRecord{}, "", false, err
	}
	s.mu.RLock()
	value, ok := s.usage[indexerID]
	s.mu.RUnlock()
	if !ok {
		return core.UsageRecord{}, "", false, nil
	}
	return value.record, value.version, true, nil
}

// CreateUsage creates a writer's ledger record if it does not exist.
func (s *Store) CreateUsage(ctx context.Context, record core.UsageRecord) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.usage[record.IndexerID]; ok {
		return "", core.ErrCASConflict
	}
	return s.storeUsageLocked(record), nil
}

// ReplaceUsage replaces a writer's ledger record at version.
func (s *Store) ReplaceUsage(ctx context.Context, record core.UsageRecord, version string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.usage[record.IndexerID]
	if !ok || version == "" || current.version != version {
		return "", core.ErrCASConflict
	}
	return s.storeUsageLocked(record), nil
}

func (s *Store) storeUsageLocked(record core.UsageRecord) string {
	s.counter++
	version := strconv.FormatInt(s.counter, 10)
	s.usage[record.IndexerID] = usageEntry{record: record, version: version}
	return version
}

// LoadObject reads a payload's object record.
func (s *Store) LoadObject(ctx context.Context, id core.ContentID) (core.ObjectRecord, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return core.ObjectRecord{}, "", false, err
	}
	s.mu.RLock()
	value, ok := s.objects[core.ObjectName(id)]
	s.mu.RUnlock()
	if !ok {
		return core.ObjectRecord{}, "", false, nil
	}
	return cloneObject(value.record), value.version, true, nil
}

// CreateObject creates a payload's object record if it does not exist.
func (s *Store) CreateObject(ctx context.Context, id core.ContentID, record core.ObjectRecord) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.objects[core.ObjectName(id)]; ok {
		return "", core.ErrCASConflict
	}
	return s.storeObjectLocked(id, record), nil
}

// ReplaceObject replaces a payload's object record at version.
func (s *Store) ReplaceObject(ctx context.Context, id core.ContentID, record core.ObjectRecord, version string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.objects[core.ObjectName(id)]
	if !ok || version == "" || current.version != version {
		return "", core.ErrCASConflict
	}
	return s.storeObjectLocked(id, record), nil
}

func (s *Store) storeObjectLocked(id core.ContentID, record core.ObjectRecord) string {
	s.counter++
	version := strconv.FormatInt(s.counter, 10)
	s.objects[core.ObjectName(id)] = objectEntry{id: id, record: cloneObject(record), version: version}
	return version
}

// LoadSweeperLease reads the sweeper lease.
func (s *Store) LoadSweeperLease(ctx context.Context) (core.SweeperLease, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return core.SweeperLease{}, "", false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lease == nil {
		return core.SweeperLease{}, "", false, nil
	}
	return s.lease.lease, s.lease.version, true, nil
}

// CreateSweeperLease creates the sweeper lease if it does not exist.
func (s *Store) CreateSweeperLease(ctx context.Context, lease core.SweeperLease) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lease != nil {
		return "", core.ErrCASConflict
	}
	return s.storeLeaseLocked(lease), nil
}

// ReplaceSweeperLease replaces the sweeper lease at version.
func (s *Store) ReplaceSweeperLease(ctx context.Context, lease core.SweeperLease, version string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lease == nil || version == "" || s.lease.version != version {
		return "", core.ErrCASConflict
	}
	return s.storeLeaseLocked(lease), nil
}

func (s *Store) storeLeaseLocked(lease core.SweeperLease) string {
	s.counter++
	version := strconv.FormatInt(s.counter, 10)
	s.lease = &leaseEntry{lease: lease, version: version}
	return version
}

// ListPinRecords visits every pin record in key order.
func (s *Store) ListPinRecords(ctx context.Context, fn func(core.PinRecord) error) error {
	s.mu.RLock()
	names := make([]string, 0, len(s.records))
	for name := range s.records {
		names = append(names, name)
	}
	slices.Sort(names)
	records := make([]core.PinRecord, len(names))
	for i, name := range names {
		records[i] = cloneRecord(s.records[name].record)
	}
	s.mu.RUnlock()
	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(record); err != nil {
			return err
		}
	}
	return nil
}

// ListObjectRecords visits every object record in name order.
func (s *Store) ListObjectRecords(ctx context.Context, fn func(core.ContentID, core.ObjectRecord) error) error {
	s.mu.RLock()
	entries := make([]objectEntry, 0, len(s.objects))
	for _, entry := range s.objects {
		entry.record = cloneObject(entry.record)
		entries = append(entries, entry)
	}
	s.mu.RUnlock()
	slices.SortFunc(entries, func(a, b objectEntry) int {
		return strings.Compare(core.ObjectName(a.id), core.ObjectName(b.id))
	})
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(entry.id, entry.record); err != nil {
			return err
		}
	}
	return nil
}

// ListUsageRecords visits every ledger record in writer-ID order.
func (s *Store) ListUsageRecords(ctx context.Context, fn func(core.UsageRecord) error) error {
	s.mu.RLock()
	records := make([]core.UsageRecord, 0, len(s.usage))
	for _, entry := range s.usage {
		records = append(records, entry.record)
	}
	s.mu.RUnlock()
	slices.SortFunc(records, func(a, b core.UsageRecord) int {
		switch {
		case a.IndexerID < b.IndexerID:
			return -1
		case a.IndexerID > b.IndexerID:
			return 1
		}
		return 0
	})
	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(record); err != nil {
			return err
		}
	}
	return nil
}

func cloneObject(record core.ObjectRecord) core.ObjectRecord {
	if record.Owner != nil {
		owner := *record.Owner
		record.Owner = &owner
	}
	return record
}

func cloneRecord(record core.PinRecord) core.PinRecord {
	record.Refs = append([]string(nil), record.Refs...)
	return record
}

var (
	_ core.PinStore   = (*Store)(nil)
	_ core.UsageStore = (*Store)(nil)
	_ core.GCStore    = (*Store)(nil)
)

// EnqueueArchive creates id's archive outbox entry unless one exists.
func (s *Store) EnqueueArchive(ctx context.Context, id core.ContentID, entry core.ArchiveEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	name := core.ArchiveEntryName(id)
	if _, ok := s.archiveQueue[name]; !ok {
		s.archiveQueue[name] = archiveQueueEntry{id: id, entry: entry}
	}
	return nil
}

// ListArchiveQueue visits a snapshot of the archive outbox in name order.
func (s *Store) ListArchiveQueue(ctx context.Context, fn func(core.ContentID, core.ArchiveEntry) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.RLock()
	names := make([]string, 0, len(s.archiveQueue))
	for name := range s.archiveQueue {
		names = append(names, name)
	}
	snapshot := make(map[string]archiveQueueEntry, len(names))
	for _, name := range names {
		snapshot[name] = s.archiveQueue[name]
	}
	s.mu.RUnlock()
	slices.Sort(names)
	for _, name := range names {
		value := snapshot[name]
		if err := fn(value.id, value.entry); err != nil {
			return err
		}
	}
	return nil
}

// DeleteArchiveEntry removes id's archive outbox entry, if any.
func (s *Store) DeleteArchiveEntry(ctx context.Context, id core.ContentID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.archiveQueue, core.ArchiveEntryName(id))
	s.mu.Unlock()
	return nil
}

// MarkArchived creates id's archived marker unless one exists.
func (s *Store) MarkArchived(ctx context.Context, id core.ContentID, marker core.ArchivedMarker) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	name := core.ArchivedMarkerName(id)
	if _, ok := s.archived[name]; !ok {
		s.archived[name] = marker
	}
	return nil
}

// IsArchived reports whether id has an archived marker.
func (s *Store) IsArchived(ctx context.Context, id core.ContentID) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.archived[core.ArchivedMarkerName(id)]
	return ok, nil
}

// ArchiveQueueLen is the number of archive outbox entries (tests).
func (s *Store) ArchiveQueueLen() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.archiveQueue)
}

// LoadArchiverLease reads the archiver lease.
func (s *Store) LoadArchiverLease(ctx context.Context) (core.SweeperLease, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return core.SweeperLease{}, "", false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.archiveLease == nil {
		return core.SweeperLease{}, "", false, nil
	}
	return s.archiveLease.lease, s.archiveLease.version, true, nil
}

// CreateArchiverLease creates the archiver lease if it does not exist.
func (s *Store) CreateArchiverLease(ctx context.Context, lease core.SweeperLease) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.archiveLease != nil {
		return "", core.ErrCASConflict
	}
	return s.storeArchiveLeaseLocked(lease), nil
}

// ReplaceArchiverLease replaces the archiver lease at version.
func (s *Store) ReplaceArchiverLease(ctx context.Context, lease core.SweeperLease, version string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.archiveLease == nil || version == "" || s.archiveLease.version != version {
		return "", core.ErrCASConflict
	}
	return s.storeArchiveLeaseLocked(lease), nil
}

func (s *Store) storeArchiveLeaseLocked(lease core.SweeperLease) string {
	s.counter++
	version := strconv.FormatInt(s.counter, 10)
	s.archiveLease = &leaseEntry{lease: lease, version: version}
	return version
}

var _ core.ArchiveStore = (*Store)(nil)
