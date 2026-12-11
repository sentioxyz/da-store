// Package arbitertls is the DA store's TLS client for the Arbiter data
// plane: the store's followers (da/arbiterallowlist,
// da/arbiterauthority) dial the Arbiter voters with it to verify that the
// server is a voter of the expected network before trusting its answer.
//
// The followers depend on arbiter-proto only, so the server identity check is
// a copy of arbiter-core's transport.VerifyVoterURIs. Both copies run the
// same test vectors (testdata/identity_vectors.json, byte-identical in both
// repositories and pinned by SHA-256 in each test): change them together.
package arbitertls

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/credentials"
)

// trustDomain is the SPIFFE trust domain of every Arbiter network identity.
const trustDomain = "sentio-network"

// roles are the identity roles arbiter-core knows.
var roles = map[string]bool{
	"voter": true, "snode": true, "verifier": true, "member": true,
	"da": true, "bootstrap": true, "operator": true, "observer": true,
}

const maxSegment = 128

// Identity is spiffe://sentio-network/<network_id>/<role>/<id>.
type Identity struct {
	NetworkID, Role, ID string
}

func (i Identity) String() string {
	return "spiffe://" + trustDomain + "/" + i.NetworkID + "/" + i.Role + "/" + i.ID
}

func parseIdentity(raw string) (Identity, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return Identity{}, fmt.Errorf("identity %q: %w", raw, err)
	}
	if u.Scheme != "spiffe" {
		return Identity{}, fmt.Errorf("identity %q: scheme is not spiffe", raw)
	}
	if u.Host != trustDomain || u.User != nil || u.Port() != "" {
		return Identity{}, fmt.Errorf("identity %q: trust domain is not %s", raw, trustDomain)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" || u.Opaque != "" {
		return Identity{}, fmt.Errorf("identity %q: query, fragment or opaque part present", raw)
	}
	if u.RawPath != "" {
		return Identity{}, fmt.Errorf("identity %q: escaped path", raw)
	}
	parts := strings.Split(strings.TrimPrefix(u.Path, "/"), "/")
	if !strings.HasPrefix(u.Path, "/") || len(parts) != 3 {
		return Identity{}, fmt.Errorf("identity %q: path is not /<network_id>/<role>/<id>", raw)
	}
	for _, p := range parts {
		if err := validSegment(p); err != nil {
			return Identity{}, fmt.Errorf("identity %q: %w", raw, err)
		}
	}
	if !roles[parts[1]] {
		return Identity{}, fmt.Errorf("identity %q: unknown role %q", raw, parts[1])
	}
	return Identity{NetworkID: parts[0], Role: parts[1], ID: parts[2]}, nil
}

func validSegment(s string) error {
	if s == "" {
		return errors.New("empty segment")
	}
	if len(s) > maxSegment {
		return fmt.Errorf("segment longer than %d bytes", maxSegment)
	}
	if s == "." || s == ".." {
		return fmt.Errorf("dot segment %q", s)
	}
	for _, c := range s {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '_', c == '-':
		default:
			return fmt.Errorf("segment %q has a character outside [A-Za-z0-9._-]", s)
		}
	}
	return nil
}

// VerifyVoterURIs accepts a server certificate's URI SANs when they name
// exactly one sentio-network identity, every spiffe URI among them parses,
// and that identity is a voter of networkID.
func VerifyVoterURIs(uris []string, networkID string) (Identity, error) {
	if networkID == "" {
		return Identity{}, errors.New("expected network id is empty")
	}
	var found []Identity
	for _, raw := range uris {
		if !strings.HasPrefix(strings.ToLower(raw), "spiffe:") {
			continue
		}
		id, err := parseIdentity(raw)
		if err != nil {
			return Identity{}, err
		}
		found = append(found, id)
	}
	if len(found) != 1 {
		return Identity{}, fmt.Errorf("certificate names %d sentio-network identities, want one", len(found))
	}
	id := found[0]
	if id.NetworkID != networkID {
		return Identity{}, fmt.Errorf("server %s belongs to network %q, want %q", id, id.NetworkID, networkID)
	}
	if id.Role != "voter" {
		return Identity{}, fmt.Errorf("server %s is not a voter", id)
	}
	return id, nil
}

// Config is the store's TLS client configuration for the Arbiter.
type Config struct {
	// CAFile is the network CA bundle. Required.
	CAFile string
	// CertFile and KeyFile are the store's own certificate (a da identity),
	// set together; required once the Arbiter data plane is mtls.
	CertFile string
	KeyFile  string
	// NetworkID the Arbiter voters must belong to. Required.
	NetworkID string
	// ServerName overrides the name verified against the voter certificate;
	// empty uses the dialled host.
	ServerName string
}

// Enabled reports whether any TLS setting is present.
func (c Config) Enabled() bool {
	return c.CAFile != "" || c.CertFile != "" || c.KeyFile != "" || c.ServerName != ""
}

// Validate checks the combination.
func (c Config) Validate() error {
	if c.CAFile == "" {
		return errors.New("arbiter TLS: the CA file is required")
	}
	if (c.CertFile == "") != (c.KeyFile == "") {
		return errors.New("arbiter TLS: the certificate and key files are set together")
	}
	if c.NetworkID == "" {
		return errors.New("arbiter TLS: the network id is required")
	}
	return nil
}

// reloadInterval bounds how often the files are re-read.
const reloadInterval = 10 * time.Second

// material is the loaded files, re-read when they change.
type material struct {
	cfg Config

	mu      sync.Mutex
	checked time.Time
	digest  [sha256.Size]byte
	cert    *tls.Certificate
	pool    *x509.CertPool
}

func (m *material) load() error {
	var certPEM, keyPEM []byte
	var err error
	if m.cfg.CertFile != "" {
		if certPEM, err = os.ReadFile(m.cfg.CertFile); err != nil {
			return fmt.Errorf("arbiter TLS: read certificate: %w", err)
		}
		if keyPEM, err = os.ReadFile(m.cfg.KeyFile); err != nil {
			return fmt.Errorf("arbiter TLS: read key: %w", err)
		}
	}
	caPEM, err := os.ReadFile(m.cfg.CAFile)
	if err != nil {
		return fmt.Errorf("arbiter TLS: read CA bundle: %w", err)
	}
	h := sha256.New()
	for _, b := range [][]byte{certPEM, keyPEM, caPEM} {
		fmt.Fprintf(h, "%d:", len(b))
		h.Write(b)
	}
	var digest [sha256.Size]byte
	copy(digest[:], h.Sum(nil))
	m.mu.Lock()
	same := digest == m.digest && m.pool != nil
	m.mu.Unlock()
	if same {
		return nil
	}
	pool := x509.NewCertPool()
	count := 0
	for rest := bytes.TrimSpace(caPEM); len(rest) > 0; rest = bytes.TrimSpace(rest) {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			return errors.New("arbiter TLS: CA bundle has trailing data that is not PEM")
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return fmt.Errorf("arbiter TLS: parse CA certificate: %w", err)
		}
		pool.AddCert(c)
		count++
	}
	if count == 0 {
		return errors.New("arbiter TLS: CA bundle holds no certificate")
	}
	var cert *tls.Certificate
	if certPEM != nil {
		c, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return fmt.Errorf("arbiter TLS: load key pair: %w", err)
		}
		cert = &c
	}
	m.mu.Lock()
	m.digest, m.cert, m.pool = digest, cert, pool
	m.mu.Unlock()
	return nil
}

// current returns the material, re-reading the files at most once per
// interval; a failed re-read keeps the last good material and is reported.
func (m *material) current(report func(error)) (*tls.Certificate, *x509.CertPool) {
	m.mu.Lock()
	due := time.Since(m.checked) >= reloadInterval
	if due {
		m.checked = time.Now()
	}
	m.mu.Unlock()
	if due {
		if err := m.load(); err != nil && report != nil {
			report(err)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cert, m.pool
}

// Credentials builds gRPC transport credentials that verify each Arbiter
// voter: the chain against the CA bundle current at the handshake, the
// dialled name (or ServerName), server-auth usage and VerifyVoterURIs.
// report receives failed reloads; it may be nil.
func Credentials(cfg Config, report func(error)) (credentials.TransportCredentials, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	m := &material{cfg: cfg}
	if err := m.load(); err != nil {
		return nil, err
	}
	m.checked = time.Now()
	return &creds{m: m, report: report}, nil
}

type creds struct {
	m      *material
	report func(error)
}

func (c *creds) config(serverName string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: serverName,
		// Go verifies against a fixed RootCAs pool, which would pin the CA
		// bundle and break CA rotation, so VerifyConnection performs the full
		// verification against the bundle current at the handshake.
		InsecureSkipVerify: true,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			if cert, _ := c.m.current(c.report); cert != nil {
				return cert, nil
			}
			return &tls.Certificate{}, nil
		},
		VerifyConnection: func(cs tls.ConnectionState) error {
			_, pool := c.m.current(c.report)
			return verifyServer(cs, serverName, pool, c.m.cfg.NetworkID)
		},
	}
}

func verifyServer(cs tls.ConnectionState, serverName string, roots *x509.CertPool, networkID string) error {
	if len(cs.PeerCertificates) == 0 {
		return errors.New("arbiter TLS: server presented no certificate")
	}
	if serverName == "" {
		return errors.New("arbiter TLS: server name is empty")
	}
	inter := x509.NewCertPool()
	for _, cert := range cs.PeerCertificates[1:] {
		inter.AddCert(cert)
	}
	leaf := cs.PeerCertificates[0]
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots: roots, Intermediates: inter, DNSName: serverName,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return fmt.Errorf("arbiter TLS: verify server certificate: %w", err)
	}
	uris := make([]string, 0, len(leaf.URIs))
	for _, u := range leaf.URIs {
		uris = append(uris, u.String())
	}
	if _, err := VerifyVoterURIs(uris, networkID); err != nil {
		return fmt.Errorf("arbiter TLS: %w", err)
	}
	return nil
}

func (c *creds) ClientHandshake(ctx context.Context, authority string, conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	name := c.m.cfg.ServerName
	if name == "" {
		name = authority
		if host, _, err := net.SplitHostPort(authority); err == nil {
			name = host
		}
	}
	return credentials.NewTLS(c.config(name)).ClientHandshake(ctx, authority, conn)
}

func (c *creds) ServerHandshake(net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("arbiter TLS: client credentials cannot serve")
}

func (c *creds) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "tls", ServerName: c.m.cfg.ServerName}
}

func (c *creds) Clone() credentials.TransportCredentials {
	cp := *c
	return &cp
}

func (c *creds) OverrideServerName(string) error { return nil }
