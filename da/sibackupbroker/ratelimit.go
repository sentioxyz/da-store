package sibackupbroker

import (
	"sync"
	"time"
)

// RateWindow is the window of the per-indexer rate limit.
const RateWindow = 24 * time.Hour

// Default per-indexer limits per RateWindow (D2 step 5).
const (
	DefaultWritePerDay = 24
	DefaultReadPerDay  = 96
)

type rateKey struct {
	indexerID uint64
	access    Access
}

// RateLimiter counts minted credentials per indexer and access over a
// sliding RateWindow. It is in memory: a restart forgets the counts, which
// at worst lets one indexer mint one more day's allowance.
type RateLimiter struct {
	limits map[Access]int

	mu     sync.Mutex
	issued map[rateKey][]time.Time // oldest first
}

// NewRateLimiter returns a limiter allowing writePerDay write and
// readPerDay read credentials per indexer per RateWindow.
func NewRateLimiter(writePerDay, readPerDay int) *RateLimiter {
	return &RateLimiter{
		limits: map[Access]int{AccessWrite: writePerDay, AccessRead: readPerDay},
		issued: map[rateKey][]time.Time{},
	}
}

// Take consumes one credential of access for indexerID at now, reporting
// false (and consuming nothing) when the indexer is at its limit.
func (l *RateLimiter) Take(indexerID uint64, access Access, now time.Time) bool {
	key := rateKey{indexerID, access}
	l.mu.Lock()
	defer l.mu.Unlock()
	times := l.issued[key]
	cutoff := now.Add(-RateWindow)
	drop := 0
	for drop < len(times) && !times[drop].After(cutoff) {
		drop++
	}
	times = times[drop:]
	if len(times) >= l.limits[access] {
		l.issued[key] = times
		return false
	}
	l.issued[key] = append(times, now)
	return true
}
