// Package peer routes cached payload objects to an owner replica and serves
// the cluster-internal peer protocol between da-store replicas.
//
// Each object has one owner, chosen by rendezvous hashing over the current
// members. Writes are pushed to the owner and a replica that misses asks the
// owner, so an object is read from the object store about once for the whole
// cluster and held about once in memory. Objects are immutable and every
// transfer is verified against its SHA-256, so membership disagreements cost
// hit rate only, never correctness, and an owner never forwards a request.
package peer

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/sentioxyz/da-store/da/blob"
)

// DNSRefreshInterval is how often DNS membership re-resolves its name.
const DNSRefreshInterval = 10 * time.Second

// Membership is the current set of peer addresses (host:port), always
// including this replica's own address.
type Membership struct {
	self    string
	members atomic.Pointer[[]string]

	// DNS mode only.
	name   string
	port   string
	lookup func(ctx context.Context, host string) ([]string, error)
}

// NewStatic fixes the member set to addrs plus self.
func NewStatic(self string, addrs []string) (*Membership, error) {
	if err := checkAddr(self); err != nil {
		return nil, fmt.Errorf("peer: self address: %w", err)
	}
	for _, addr := range addrs {
		if err := checkAddr(addr); err != nil {
			return nil, fmt.Errorf("peer: member address: %w", err)
		}
	}
	m := &Membership{self: self}
	m.set(addrs)
	return m, nil
}

// NewDNS resolves name (a headless Service) to the member IPs, each on the
// port of self. Until the first successful lookup, self is the only member.
// lookup is net.DefaultResolver.LookupHost when nil.
func NewDNS(self, name string, lookup func(ctx context.Context, host string) ([]string, error)) (*Membership, error) {
	if err := checkAddr(self); err != nil {
		return nil, fmt.Errorf("peer: self address: %w", err)
	}
	if name == "" {
		return nil, errors.New("peer: empty DNS name")
	}
	_, port, _ := net.SplitHostPort(self)
	if lookup == nil {
		lookup = net.DefaultResolver.LookupHost
	}
	m := &Membership{self: self, name: name, port: port, lookup: lookup}
	m.set(nil)
	return m, nil
}

func checkAddr(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if host == "" || port == "" {
		return fmt.Errorf("%q needs a host and a port", addr)
	}
	return nil
}

func (m *Membership) set(addrs []string) {
	members := append([]string{m.self}, addrs...)
	slices.Sort(members)
	members = slices.Compact(members)
	m.members.Store(&members)
}

// Self is this replica's address.
func (m *Membership) Self() string { return m.self }

// Members is the current sorted member set; the caller must not modify it.
func (m *Membership) Members() []string { return *m.members.Load() }

// Refresh re-resolves the DNS name once. A failed lookup keeps the previous
// member set. It is a no-op for static membership.
func (m *Membership) Refresh(ctx context.Context) error {
	if m.lookup == nil {
		return nil
	}
	hosts, err := m.lookup(ctx, m.name)
	if err != nil {
		return fmt.Errorf("peer: resolve %s: %w", m.name, err)
	}
	addrs := make([]string, 0, len(hosts))
	for _, host := range hosts {
		addrs = append(addrs, net.JoinHostPort(host, m.port))
	}
	m.set(addrs)
	return nil
}

// Run refreshes DNS membership every DNSRefreshInterval until ctx ends.
// onError, when non-nil, observes failed lookups.
func (m *Membership) Run(ctx context.Context, onError func(error)) {
	if m.lookup == nil {
		return
	}
	ticker := time.NewTicker(DNSRefreshInterval)
	defer ticker.Stop()
	for {
		lookupCtx, cancel := context.WithTimeout(ctx, DNSRefreshInterval)
		err := m.Refresh(lookupCtx)
		cancel()
		if err != nil && onError != nil && ctx.Err() == nil {
			onError(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Owner picks the member with the highest rendezvous score for id; ties go
// to the smaller address. Adding or removing a member moves only the
// objects that member gains or loses.
func Owner(members []string, id blob.ID) string {
	var best string
	var bestScore uint64
	for _, member := range members {
		score := rendezvousScore(member, id)
		if best == "" || score > bestScore || (score == bestScore && member < best) {
			best, bestScore = member, score
		}
	}
	return best
}

func rendezvousScore(member string, id blob.ID) uint64 {
	h := sha256.New()
	h.Write([]byte(member))
	h.Write([]byte{0})
	h.Write(id.Hash[:])
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], id.Length)
	h.Write(length[:])
	return binary.BigEndian.Uint64(h.Sum(nil)[:8])
}
