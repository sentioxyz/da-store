package writeauth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

// Writer is one allowlisted writer: an si_indexers entry.
type Writer struct {
	IndexerID   uint64 `json:"indexer_id"`
	Signer      string `json:"signer"`
	SNodeNodeID string `json:"snode_node_id"`
}

// Allowlist is the set of writers of one network.
type Allowlist struct {
	NetworkID string   `json:"network_id"`
	Writers   []Writer `json:"writers"`

	byIndexer map[uint64]Writer
	// pending marks the placeholder of NewPendingVerifier.
	pending bool
}

var addressPattern = regexp.MustCompile(`^0x[0-9a-f]{40}$`)

// ParseAllowlist parses and validates the JSON allowlist file format:
//
//	{"network_id":"…","writers":[{"indexer_id":0,"signer":"0x…","snode_node_id":"…"}]}
//
// It applies the checks of NewAllowlist.
func ParseAllowlist(data []byte) (*Allowlist, error) {
	var list Allowlist
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&list); err != nil {
		return nil, fmt.Errorf("writeauth: allowlist: %w", err)
	}
	return NewAllowlist(list.NetworkID, list.Writers)
}

// NewAllowlist validates writers and returns the allowlist of networkID.
// Signers must be lowercase 0x-prefixed addresses; indexer ids, signers and
// node ids are each unique.
func NewAllowlist(networkID string, writers []Writer) (*Allowlist, error) {
	if strings.TrimSpace(networkID) == "" {
		return nil, errors.New("writeauth: allowlist: network_id is required")
	}
	list := &Allowlist{NetworkID: networkID, Writers: writers, byIndexer: make(map[uint64]Writer, len(writers))}
	signers := make(map[string]bool, len(writers))
	nodes := make(map[string]bool, len(writers))
	for index, writer := range writers {
		if !addressPattern.MatchString(writer.Signer) {
			return nil, fmt.Errorf("writeauth: allowlist: writers[%d].signer must be lowercase 0x + 40 hex", index)
		}
		if strings.TrimSpace(writer.SNodeNodeID) == "" {
			return nil, fmt.Errorf("writeauth: allowlist: writers[%d].snode_node_id is required", index)
		}
		if _, dup := list.byIndexer[writer.IndexerID]; dup {
			return nil, fmt.Errorf("writeauth: allowlist: duplicate indexer_id %d", writer.IndexerID)
		}
		if signers[writer.Signer] {
			return nil, fmt.Errorf("writeauth: allowlist: duplicate signer %s", writer.Signer)
		}
		if nodes[writer.SNodeNodeID] {
			return nil, fmt.Errorf("writeauth: allowlist: duplicate snode_node_id %q", writer.SNodeNodeID)
		}
		list.byIndexer[writer.IndexerID] = writer
		signers[writer.Signer] = true
		nodes[writer.SNodeNodeID] = true
	}
	return list, nil
}

// SameWriters reports whether other lists exactly the same writers, in the
// same order.
func (l *Allowlist) SameWriters(other *Allowlist) bool {
	if other == nil || len(l.Writers) != len(other.Writers) {
		return false
	}
	for i := range l.Writers {
		if l.Writers[i] != other.Writers[i] {
			return false
		}
	}
	return true
}

// Rejection reasons, used as metric label values.
const (
	ReasonMissing    = "missing"
	ReasonMalformed  = "malformed"
	ReasonNotAllowed = "not_allowed"
	ReasonStale      = "stale"
	// ReasonUnavailable: the verifier has no allowlist yet (its source,
	// the arbiter, has not answered since startup).
	ReasonUnavailable = "unavailable"
)

// Error is a verification failure with a bounded reason.
type Error struct {
	Reason string
	Detail string
}

func (e *Error) Error() string { return "put token " + e.Reason + ": " + e.Detail }

// Identity is an authenticated writer together with the content the token
// authorises.
type Identity struct {
	Writer        Writer
	PayloadHash   string
	PayloadLength uint64
}

// Verifier checks put tokens against the current allowlist.
type Verifier struct {
	allowlist atomic.Pointer[Allowlist]
	maxSkew   time.Duration
	now       func() time.Time
}

// DefaultMaxSkew bounds |now - iat|.
const DefaultMaxSkew = 5 * time.Minute

// NewVerifier returns a verifier over list. maxSkew <= 0 selects
// DefaultMaxSkew.
func NewVerifier(list *Allowlist, maxSkew time.Duration) (*Verifier, error) {
	if list == nil {
		return nil, errors.New("writeauth: nil allowlist")
	}
	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	verifier := &Verifier{maxSkew: maxSkew, now: time.Now}
	verifier.allowlist.Store(list)
	return verifier, nil
}

// NewPendingVerifier returns a verifier for networkID that has no allowlist
// yet: every well-formed token fails with ReasonUnavailable until the first
// SetAllowlist.
func NewPendingVerifier(networkID string, maxSkew time.Duration) (*Verifier, error) {
	list, err := NewAllowlist(networkID, nil)
	if err != nil {
		return nil, err
	}
	list.pending = true
	return NewVerifier(list, maxSkew)
}

// Ready reports whether the verifier holds an allowlist (always true unless
// it was built by NewPendingVerifier and has not been given one).
func (v *Verifier) Ready() bool { return !v.allowlist.Load().pending }

// SetAllowlist atomically replaces the allowlist. A list for another network
// is refused: the network is fixed for the process.
func (v *Verifier) SetAllowlist(list *Allowlist) error {
	if list == nil {
		return errors.New("writeauth: nil allowlist")
	}
	if current := v.allowlist.Load(); current.NetworkID != list.NetworkID {
		return fmt.Errorf("writeauth: allowlist network_id changed from %q to %q; restart to change networks", current.NetworkID, list.NetworkID)
	}
	v.allowlist.Store(list)
	return nil
}

// Allowlist returns the current allowlist.
func (v *Verifier) Allowlist() *Allowlist { return v.allowlist.Load() }

// Verify authenticates token. Errors are *Error.
func (v *Verifier) Verify(token string) (Identity, error) {
	if token == "" {
		return Identity{}, &Error{Reason: ReasonMissing, Detail: "no " + MetadataKey + " metadata"}
	}
	claims, signer, err := Parse(token)
	if err != nil {
		return Identity{}, &Error{Reason: ReasonMalformed, Detail: err.Error()}
	}
	list := v.allowlist.Load()
	if list.pending {
		return Identity{}, &Error{Reason: ReasonUnavailable, Detail: "the write allowlist has not been loaded yet"}
	}
	if claims.NetworkID != list.NetworkID {
		return Identity{}, &Error{Reason: ReasonNotAllowed, Detail: fmt.Sprintf("network_id %q is not this store's network", claims.NetworkID)}
	}
	writer, ok := list.byIndexer[claims.IndexerID]
	if !ok {
		return Identity{}, &Error{Reason: ReasonNotAllowed, Detail: fmt.Sprintf("indexer %d is not an allowlisted writer", claims.IndexerID)}
	}
	if writer.Signer != signer {
		return Identity{}, &Error{Reason: ReasonNotAllowed, Detail: fmt.Sprintf("indexer %d is not signed by its enrolled signer", claims.IndexerID)}
	}
	if writer.SNodeNodeID != claims.SNodeNodeID {
		return Identity{}, &Error{Reason: ReasonNotAllowed, Detail: fmt.Sprintf("indexer %d snode_node_id mismatch", claims.IndexerID)}
	}
	skew := v.now().Sub(time.Unix(claims.IssuedAt, 0))
	if skew < -v.maxSkew || skew > v.maxSkew {
		return Identity{}, &Error{Reason: ReasonStale, Detail: fmt.Sprintf("iat is %s from the store clock (max %s)", skew.Round(time.Second), v.maxSkew)}
	}
	return Identity{Writer: writer, PayloadHash: claims.PayloadHash, PayloadLength: claims.PayloadLength}, nil
}

// LoadAllowlistFile reads and parses an allowlist file.
func LoadAllowlistFile(path string) (*Allowlist, []byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("writeauth: read allowlist: %w", err)
	}
	list, err := ParseAllowlist(data)
	if err != nil {
		return nil, nil, err
	}
	return list, data, nil
}

// WatchFile re-reads path every interval and installs a changed allowlist.
// A file that fails to read or parse keeps the current allowlist and is
// reported through onError. It returns when ctx ends. A mounted ConfigMap is
// replaced by a symlink swap, so content comparison (not mtime) detects it.
func (v *Verifier) WatchFile(ctx context.Context, path string, initial []byte, interval time.Duration, onReload func(*Allowlist), onError func(error)) {
	last := initial
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		data, err := os.ReadFile(path)
		if err != nil {
			onError(fmt.Errorf("writeauth: reload allowlist: %w", err))
			continue
		}
		if bytes.Equal(data, last) {
			continue
		}
		list, err := ParseAllowlist(data)
		if err == nil {
			err = v.SetAllowlist(list)
		}
		if err != nil {
			onError(err)
			continue
		}
		last = data
		if onReload != nil {
			onReload(list)
		}
	}
}
