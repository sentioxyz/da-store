package writeauth

import (
	"slices"
	"sync/atomic"
)

// Quarantine is the set of indexers whose host must refuse its own tables:
// the arbiter's TableRegistrySnapshot.quarantined_indexers (quarantined, or
// released with rejected parts not yet cleaned). The store refuses, or only
// counts, puts authenticated to one of them. It is safe for concurrent use.
type Quarantine struct {
	set atomic.Pointer[quarantineSet]
}

type quarantineSet struct {
	ids     []uint64
	members map[uint64]struct{}
}

// NewQuarantine returns an empty set.
func NewQuarantine() *Quarantine {
	q := &Quarantine{}
	q.set.Store(&quarantineSet{members: map[uint64]struct{}{}})
	return q
}

// Set replaces the set with ids (any order, duplicates ignored) and reports
// whether it changed.
func (q *Quarantine) Set(ids []uint64) bool {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	if slices.Equal(sorted, q.set.Load().ids) {
		return false
	}
	members := make(map[uint64]struct{}, len(sorted))
	for _, id := range sorted {
		members[id] = struct{}{}
	}
	q.set.Store(&quarantineSet{ids: sorted, members: members})
	return true
}

// Contains reports whether indexerID is quarantined.
func (q *Quarantine) Contains(indexerID uint64) bool {
	_, ok := q.set.Load().members[indexerID]
	return ok
}

// IDs returns the quarantined indexer ids, ascending.
func (q *Quarantine) IDs() []uint64 { return slices.Clone(q.set.Load().ids) }
