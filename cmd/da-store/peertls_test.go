package main

import (
	"context"
	"crypto/sha256"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/arbiter-core/transport"
	"github.com/sentioxyz/arbiter-core/transport/transporttest"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/peer"
)

// peerSecurity is a store's listenSecurity for the peer plane with id's
// certificate, and its registry.
func peerSecurity(t *testing.T, ca *transporttest.CA, id transport.Identity, mode transport.Mode, dialTLS bool) (*listenSecurity, *prometheus.Registry) {
	t.Helper()
	files := transporttest.Node(t, ca, id)
	cfg := defaultConfig()
	cfg.CacheMaxBytes = 1 << 20
	cfg.PeerListenAddr, cfg.PeerSelfAddr, cfg.PeerAddrs = "127.0.0.1:0", "127.0.0.1:1", "127.0.0.1:1"
	cfg.PeerTLSMode = string(mode)
	if dialTLS {
		cfg.PeerTLSDial = peerDialTLS
	}
	cfg.ListenTLSCertFile, cfg.ListenTLSKeyFile, cfg.ListenTLSCAFile = files.CertFile, files.KeyFile, files.CAFile
	cfg.ListenTLSNetworkID = tlsTestNetwork
	if err := cfg.validateListenTLS(); err != nil {
		t.Fatal(err)
	}
	s, err := newListenSecurity(cfg, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	registry := prometheus.NewRegistry()
	if err := s.register(registry); err != nil {
		t.Fatal(err)
	}
	return s, registry
}

// servePeerPlane serves a stub owner (every GET answers payload) through
// the peer plane's listener wrapping and HTTP admission.
func servePeerPlane(t *testing.T, s *listenSecurity, payload []byte) string {
	t.Helper()
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	lis, err := s.wrap("peer", inner)
	if err != nil {
		t.Fatal(err)
	}
	server := peer.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	s.peerHTTP(server)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(func() { _ = server.Close() })
	return lis.Addr().String()
}

func peerGet(t *testing.T, tlsFrom *listenSecurity, owner string, id blob.ID) ([]byte, error) {
	t.Helper()
	membership, err := peer.NewStatic("127.0.0.1:1", []string{"127.0.0.1:1", owner})
	if err != nil {
		t.Fatal(err)
	}
	client, err := peer.NewClient(membership, nil, peer.ClientOptions{TLS: tlsFrom.peerClientTLS()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	data, _, err := client.Get(ctx, owner, id)
	return data, err
}

func TestPeerPlaneMTLSAdmitsOnlyStores(t *testing.T) {
	ca := transporttest.NewCA(t, "network")
	payload := []byte("peer payload")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}
	owner, registry := peerSecurity(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-0"), transport.ModeMTLS, true)
	addr := servePeerPlane(t, owner, payload)

	replica, _ := peerSecurity(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-1"), transport.ModeMTLS, true)
	got, err := peerGet(t, replica, addr, id)
	if err != nil || string(got) != string(payload) {
		t.Fatalf("da replica Get = %q, %v; want the payload", got, err)
	}

	snode, _ := peerSecurity(t, ca, identity(tlsTestNetwork, transport.RoleSNode, "snode-1"), transport.ModeOff, true)
	if _, err := peerGet(t, snode, addr, id); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("snode Get = %v; want 403 Forbidden", err)
	}

	plain, _ := peerSecurity(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-2"), transport.ModeDual, false)
	if _, err := peerGet(t, plain, addr, id); err == nil {
		t.Fatal("plaintext Get against an mtls owner succeeded")
	}

	foreign, _ := peerSecurity(t, ca, identity("other-network", transport.RoleDA, "store-9"), transport.ModeMTLS, true)
	if _, err := peerGet(t, foreign, addr, id); err == nil {
		t.Fatal("a store of another network reached the owner")
	}

	for _, c := range []struct{ role, result string }{{"da", "ok"}, {"snode", "denied"}} {
		labels := map[string]string{"plane": "peer", "security": "tls", "role": c.role, "result": c.result}
		if got := sumMetric(t, registry, "da_store_transport_rpcs_total", labels); got != 1 {
			t.Errorf("da_store_transport_rpcs_total%v = %v, want 1", labels, got)
		}
	}
	if got := sumMetric(t, registry, "da_store_listener_refused_total", map[string]string{"plane": "peer", "reason": "plaintext"}); got < 1 {
		t.Errorf("plaintext refusals on peer = %v, want at least 1", got)
	}
}

func TestPeerClientRefusesAnOwnerThatIsNotAStore(t *testing.T) {
	ca := transporttest.NewCA(t, "network")
	payload := []byte("x")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: 1}
	// An owner serving a voter certificate: the chain is good, the role is not.
	impostor, _ := peerSecurity(t, ca, identity(tlsTestNetwork, transport.RoleVoter, "voter-0"), transport.ModeTLS, true)
	addr := servePeerPlane(t, impostor, payload)
	replica, _ := peerSecurity(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-1"), transport.ModeOff, true)
	if _, err := peerGet(t, replica, addr, id); err == nil {
		t.Fatal("the peer client accepted an owner whose certificate is not a da identity")
	}
	// An owner of an unknown CA.
	stranger := transporttest.NewCA(t, "stranger")
	other, _ := peerSecurity(t, stranger, identity(tlsTestNetwork, transport.RoleDA, "store-0"), transport.ModeTLS, true)
	addr = servePeerPlane(t, other, payload)
	if _, err := peerGet(t, replica, addr, id); err == nil {
		t.Fatal("the peer client accepted an owner of an unknown CA")
	}
}

func TestPeerPlaneDualServesPlaintextReplicas(t *testing.T) {
	ca := transporttest.NewCA(t, "network")
	payload := []byte("dual")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}
	owner, registry := peerSecurity(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-0"), transport.ModeDual, false)
	addr := servePeerPlane(t, owner, payload)
	plain, _ := peerSecurity(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-1"), transport.ModeDual, false)
	if got, err := peerGet(t, plain, addr, id); err != nil || string(got) != "dual" {
		t.Fatalf("plaintext Get on dual = %q, %v", got, err)
	}
	tlsReplica, _ := peerSecurity(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-2"), transport.ModeDual, true)
	if got, err := peerGet(t, tlsReplica, addr, id); err != nil || string(got) != "dual" {
		t.Fatalf("TLS Get on dual = %q, %v", got, err)
	}
	if got := sumMetric(t, registry, "da_store_transport_rpcs_total", map[string]string{"plane": "peer", "role": "anonymous", "result": "ok"}); got != 1 {
		t.Errorf("anonymous peer requests = %v, want 1", got)
	}
	if got := sumMetric(t, registry, "da_store_transport_rpcs_total", map[string]string{"plane": "peer", "role": "da", "security": "tls", "result": "ok"}); got != 1 {
		t.Errorf("da TLS peer requests = %v, want 1", got)
	}
}

func TestPeerTLSValidation(t *testing.T) {
	ca := transporttest.NewCA(t, "network")
	files := transporttest.Node(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-0"))
	full := func(c *config) {
		c.ListenTLSCertFile, c.ListenTLSKeyFile, c.ListenTLSCAFile = files.CertFile, files.KeyFile, files.CAFile
		c.ListenTLSNetworkID = tlsTestNetwork
		c.CacheMaxBytes = 1 << 20
		c.PeerListenAddr, c.PeerSelfAddr, c.PeerAddrs = ":9003", "10.0.0.1:9003", "10.0.0.1:9003"
	}
	cases := []struct {
		name  string
		edit  func(*config)
		error string
	}{
		{"default off", func(*config) {}, ""},
		{"unknown peer mode", func(c *config) { full(c); c.PeerTLSMode = "on" }, "--peer-tls-mode"},
		{"unknown dial", func(c *config) { full(c); c.PeerTLSDial = "mtls" }, "--peer-tls-dial must be plaintext or tls"},
		{"peer TLS without peers", func(c *config) {
			full(c)
			c.PeerListenAddr, c.PeerSelfAddr, c.PeerAddrs = "", "", ""
			c.PeerTLSMode = "dual"
		}, "need --peer-listen-addr"},
		{"mtls dialling plaintext", func(c *config) { full(c); c.PeerTLSMode = "mtls" }, "need --peer-tls-dial=tls"},
		{"dial tls without files", func(c *config) {
			c.CacheMaxBytes = 1 << 20
			c.PeerListenAddr, c.PeerSelfAddr, c.PeerAddrs = ":9003", "10.0.0.1:9003", "10.0.0.1:9003"
			c.PeerTLSDial = "tls"
		}, "--listen-tls-cert-file"},
		{"dual dialling plaintext", func(c *config) { full(c); c.PeerTLSMode = "dual" }, ""},
		{"dual dialling tls", func(c *config) { full(c); c.PeerTLSMode = "dual"; c.PeerTLSDial = "tls" }, ""},
		{"mtls dialling tls", func(c *config) { full(c); c.PeerTLSMode = "mtls"; c.PeerTLSDial = "tls" }, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultConfig()
			tc.edit(&cfg)
			err := cfg.validateListenTLS()
			if tc.error == "" {
				if err != nil {
					t.Fatalf("validateListenTLS = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.error) {
				t.Fatalf("validateListenTLS = %v, want an error containing %q", err, tc.error)
			}
		})
	}
}
