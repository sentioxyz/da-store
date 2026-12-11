// Package quota is a per-writer rate quota: a put-count bucket and a byte
// bucket per key, both token buckets. It is process-local; with several
// replicas behind one Service each replica enforces its own copy.
package quota

import (
	"errors"
	"math"
	"sync"
	"time"
)

// Config sizes both buckets. Rates are per second; a burst is the bucket
// capacity and the most one key may spend at once.
type Config struct {
	PutsPerSecond  float64
	PutsBurst      uint64
	BytesPerSecond float64
	BytesBurst     uint64
}

// Validate refuses a config with a zero rate or burst.
func (c Config) Validate() error {
	if !(c.PutsPerSecond > 0) || !(c.BytesPerSecond > 0) || c.PutsBurst == 0 || c.BytesBurst == 0 {
		return errors.New("quota: rates and bursts must be positive")
	}
	return nil
}

// Dimensions of a refusal, used as metric label values.
const (
	DimensionPuts  = "puts"
	DimensionBytes = "bytes"
)

// Decision is the outcome of one Charge.
type Decision struct {
	Allowed bool
	// Dimension and RetryAfter are set when Allowed is false: the exhausted
	// bucket (puts first) and the wait until both buckets could cover the
	// charge.
	Dimension  string
	RetryAfter time.Duration
}

type bucket struct {
	tokens float64
	last   time.Time
}

func (b *bucket) refill(now time.Time, rate float64, capacity float64) {
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = math.Min(capacity, b.tokens+elapsed*rate)
	}
	b.last = now
}

func wait(have, need, rate float64) time.Duration {
	if have >= need {
		return 0
	}
	return time.Duration((need - have) / rate * float64(time.Second))
}

type keyState struct {
	puts  bucket
	bytes bucket
}

// Limiter holds the buckets of every key. Keys are expected to be bounded
// (allowlisted writers), so buckets are never evicted.
type Limiter struct {
	cfg Config
	now func() time.Time

	mu   sync.Mutex
	keys map[string]*keyState
}

// New returns a limiter; cfg must validate.
func New(cfg Config) (*Limiter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Limiter{cfg: cfg, now: time.Now, keys: make(map[string]*keyState)}, nil
}

// Charge spends puts and bytes from key's buckets if both can cover them,
// and spends nothing otherwise. A charge larger than a burst can never be
// covered; the caller sizes bursts at or above the largest single charge.
func (l *Limiter) Charge(key string, puts, bytes uint64) Decision {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	state, ok := l.keys[key]
	if !ok {
		state = &keyState{
			puts:  bucket{tokens: float64(l.cfg.PutsBurst), last: now},
			bytes: bucket{tokens: float64(l.cfg.BytesBurst), last: now},
		}
		l.keys[key] = state
	}
	state.puts.refill(now, l.cfg.PutsPerSecond, float64(l.cfg.PutsBurst))
	state.bytes.refill(now, l.cfg.BytesPerSecond, float64(l.cfg.BytesBurst))
	needPuts, needBytes := float64(puts), float64(bytes)
	putsWait := wait(state.puts.tokens, needPuts, l.cfg.PutsPerSecond)
	bytesWait := wait(state.bytes.tokens, needBytes, l.cfg.BytesPerSecond)
	if putsWait == 0 && bytesWait == 0 {
		state.puts.tokens -= needPuts
		state.bytes.tokens -= needBytes
		return Decision{Allowed: true}
	}
	decision := Decision{Dimension: DimensionPuts, RetryAfter: max(putsWait, bytesWait)}
	if putsWait == 0 {
		decision.Dimension = DimensionBytes
	}
	return decision
}
