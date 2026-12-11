package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/arbiter-core/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Inbound transport security of the data (PayloadStore) and control
// (PayloadLifecycle) gRPC planes. It reuses arbiter-core's
// transport: TLS 1.3, certificate and CA bundle re-read from their files,
// client certificates that must name one spiffe://sentio-network/<network>/
// <role>/<id> identity of --listen-tls-network-id, and a first-byte demux so
// one port serves plaintext and TLS during the rollout (dual).
//
// Each plane admits only some roles. A caller that presents a certificate of
// another role is refused PERMISSION_DENIED in every TLS mode; a caller with
// no certificate is admitted in dual and tls (anonymous) and cannot complete
// the handshake in mtls.

// planeRoles are the identity roles each plane admits.
var planeRoles = map[string][]transport.Role{
	// Indexers (snode) and members put and fetch, verifiers fetch, the
	// Arbiter voters put history archives and fetch, and observers (the
	// history-verify job) fetch. A put still needs its own signed token
	// under --write-auth=enforce, whatever the transport identity.
	"data": {transport.RoleSNode, transport.RoleMember, transport.RoleVerifier, transport.RoleVoter, transport.RoleObserver},
	// Only the Arbiter leader pins and releases.
	"control": {transport.RoleVoter},
	// The peer cache protocol (--peer-listen-addr) is replica to replica:
	// only another store's da certificate.
	"peer": {transport.RoleDA},
}

// Peer-protocol dial modes (--peer-tls-dial).
const (
	peerDialPlaintext = "plaintext"
	peerDialTLS       = "tls"
)

func (cfg config) peerTLSMode() (transport.Mode, error) {
	mode, err := transport.ParseMode(cfg.PeerTLSMode)
	if err != nil {
		return "", fmt.Errorf("--peer-tls-mode: %w", err)
	}
	return mode, nil
}

func (cfg config) peerDialsTLS() (bool, error) {
	switch strings.TrimSpace(cfg.PeerTLSDial) {
	case "", peerDialPlaintext:
		return false, nil
	case peerDialTLS:
		return true, nil
	default:
		return false, fmt.Errorf("--peer-tls-dial must be plaintext or tls (got %q)", cfg.PeerTLSDial)
	}
}

func (cfg config) dataTLSMode() (transport.Mode, error) {
	mode, err := transport.ParseMode(cfg.DataTLSMode)
	if err != nil {
		return "", fmt.Errorf("--data-tls-mode: %w", err)
	}
	return mode, nil
}

func (cfg config) controlTLSMode() (transport.Mode, error) {
	mode, err := transport.ParseMode(cfg.ControlTLSMode)
	if err != nil {
		return "", fmt.Errorf("--control-tls-mode: %w", err)
	}
	return mode, nil
}

func (cfg config) listenTLSFiles() transport.Files {
	return transport.Files{
		CertFile: strings.TrimSpace(cfg.ListenTLSCertFile),
		KeyFile:  strings.TrimSpace(cfg.ListenTLSKeyFile),
		CAFile:   strings.TrimSpace(cfg.ListenTLSCAFile),
	}
}

func (cfg config) listenTLSFlagsSet() bool {
	f := cfg.listenTLSFiles()
	return f.CertFile != "" || f.KeyFile != "" || f.CAFile != "" || strings.TrimSpace(cfg.ListenTLSNetworkID) != ""
}

// validateListenTLS refuses an unknown mode, a TLS mode without the server
// certificate, key, CA bundle and network id, those flags without a TLS mode,
// and TLS in dev mode.
func (cfg config) validateListenTLS() error {
	dataMode, err := cfg.dataTLSMode()
	if err != nil {
		return err
	}
	controlMode, err := cfg.controlTLSMode()
	if err != nil {
		return err
	}
	peerMode, err := cfg.peerTLSMode()
	if err != nil {
		return err
	}
	peerDial, err := cfg.peerDialsTLS()
	if err != nil {
		return err
	}
	if (peerMode.UsesTLS() || peerDial) && !cfg.peersEnabled() {
		return errors.New("--peer-tls-mode and --peer-tls-dial need --peer-listen-addr (peer owners)")
	}
	if (peerMode == transport.ModeTLS || peerMode == transport.ModeMTLS) && !peerDial {
		return fmt.Errorf("--peer-tls-mode=%s refuses plaintext, so this replica's own pushes and gets need --peer-tls-dial=tls", peerMode)
	}
	tls := dataMode.UsesTLS() || controlMode.UsesTLS() || peerMode.UsesTLS() || peerDial
	if !tls {
		if cfg.listenTLSFlagsSet() {
			return errors.New("--listen-tls-* need --data-tls-mode, --control-tls-mode or --peer-tls-mode dual, tls or mtls, or --peer-tls-dial=tls")
		}
		return nil
	}
	if cfg.Dev {
		return errors.New("--data-tls-mode, --control-tls-mode and the peer TLS flags are not supported with --dev (plaintext loopback only)")
	}
	files := cfg.listenTLSFiles()
	switch {
	case files.CertFile == "" || files.KeyFile == "":
		return errors.New("a TLS listener or peer dial needs --listen-tls-cert-file and --listen-tls-key-file")
	case files.CAFile == "":
		return errors.New("a TLS listener needs --listen-tls-ca-file to verify client certificates")
	case strings.TrimSpace(cfg.ListenTLSNetworkID) == "":
		return errors.New("a TLS listener needs --listen-tls-network-id: client certificates must name this network")
	}
	return nil
}

// listenSecurity builds each plane's listener wrapping and gRPC options.
type listenSecurity struct {
	reloader *transport.Reloader
	modes    map[string]transport.Mode
	network  string
	// peerDialTLS: this replica dials the other replicas' peer plane over
	// TLS (--peer-tls-dial=tls).
	peerDialTLS bool

	connections *prometheus.CounterVec
	refused     *prometheus.CounterVec
	rpcs        *prometheus.CounterVec
}

// newListenSecurity loads the store's certificate when a plane serves TLS
// or the peer client dials TLS. It returns nil when every plane is off and
// the peers dial plaintext, leaving everything exactly as before. The
// transport metrics are registered separately (register), once the read
// path's registry exists: the peer client is built before it.
func newListenSecurity(cfg config, logger *log.Logger) (*listenSecurity, error) {
	dataMode, err := cfg.dataTLSMode()
	if err != nil {
		return nil, err
	}
	controlMode, err := cfg.controlTLSMode()
	if err != nil {
		return nil, err
	}
	peerMode, err := cfg.peerTLSMode()
	if err != nil {
		return nil, err
	}
	peerDial, err := cfg.peerDialsTLS()
	if err != nil {
		return nil, err
	}
	if !dataMode.UsesTLS() && !controlMode.UsesTLS() && !peerMode.UsesTLS() && !peerDial {
		return nil, nil
	}
	reloader, err := transport.NewReloader(cfg.listenTLSFiles(), transport.ReloaderOptions{
		OnError:  func(err error) { logger.Printf("listen TLS: reload failed, keeping the last good files: %v", err) },
		OnReload: func() { logger.Printf("listen TLS: reloaded the server certificate and CA bundle") },
	})
	if err != nil {
		return nil, fmt.Errorf("listen TLS: %w", err)
	}
	if reloader.Certificate() == nil {
		return nil, errors.New("listen TLS: the server certificate did not load")
	}
	s := &listenSecurity{
		reloader:    reloader,
		modes:       map[string]transport.Mode{"data": dataMode, "control": controlMode, "peer": peerMode},
		network:     strings.TrimSpace(cfg.ListenTLSNetworkID),
		peerDialTLS: peerDial,
		connections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_listener_connections_total",
			Help: "Connections delivered to a plane that serves TLS, by plane (data, control, peer) and kind (plaintext or tls).",
		}, []string{"plane", "kind"}),
		refused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_listener_refused_total",
			Help: "Connections a plane closed before delivery, by plane and reason (first_byte, handshake, plaintext, pending_cap, per_ip_cap).",
		}, []string{"plane", "reason"}),
		rpcs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_transport_rpcs_total",
			Help: "Requests on a plane that serves TLS (gRPC calls; peer protocol requests on the peer plane), by plane, security (plaintext or tls), caller role (anonymous without a certificate) and result (ok or denied).",
		}, []string{"plane", "security", "role", "result"}),
	}
	for _, plane := range []string{"data", "control", "peer"} {
		if mode := s.modes[plane]; mode != transport.ModeOff {
			logger.Printf("%s plane transport %s: client certificates must name a %v identity of network %q", plane, mode, planeRoles[plane], s.network)
		}
	}
	if s.peerDialTLS {
		logger.Printf("peer client dials TLS: every owner must present a da identity of network %q", s.network)
	}
	return s, nil
}

// register adds the transport metrics to registry; nil s or registry is a
// no-op.
func (s *listenSecurity) register(registry prometheus.Registerer) error {
	if s == nil || registry == nil {
		return nil
	}
	for _, c := range []prometheus.Collector{s.connections, s.refused, s.rpcs} {
		if err := registry.Register(c); err != nil {
			return fmt.Errorf("listen TLS: register metrics: %w", err)
		}
	}
	return nil
}

// mode is the plane's transport mode; off when s is nil.
func (s *listenSecurity) mode(plane string) transport.Mode {
	if s == nil {
		return transport.ModeOff
	}
	return s.modes[plane]
}

// wrap returns inner unchanged when the plane is off, otherwise the
// classifying listener of the plane's mode.
func (s *listenSecurity) wrap(plane string, inner net.Listener) (net.Listener, error) {
	mode := s.mode(plane)
	if mode == transport.ModeOff {
		return inner, nil
	}
	protos := []string{"h2"}
	if plane == "peer" {
		// net/http serves the handshaken connection as plain HTTP/1.1.
		protos = []string{"http/1.1"}
	}
	tlsConfig, err := transport.ServerTLSConfig(s.reloader, transport.ServerOptions{
		Mode:       mode,
		NetworkID:  s.network,
		NextProtos: protos,
	})
	if err != nil {
		return nil, fmt.Errorf("%s plane: %w", plane, err)
	}
	return transport.NewListener(inner, transport.ListenerOptions{
		Mode:       mode,
		TLS:        tlsConfig,
		OnAccepted: func(kind string) { s.connections.WithLabelValues(plane, kind).Inc() },
		OnRefused:  func(reason string) { s.refused.WithLabelValues(plane, reason).Inc() },
	})
}

// serverOptions are the gRPC options a plane adds to the shared ones: the
// credentials that surface the listener's TLS state, and the role check.
func (s *listenSecurity) serverOptions(plane string) []grpc.ServerOption {
	if s.mode(plane) == transport.ModeOff {
		return nil
	}
	return []grpc.ServerOption{
		grpc.Creds(transport.ServerCredentials()),
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if err := s.admit(ctx, plane); err != nil {
				return nil, err
			}
			return handler(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if err := s.admit(stream.Context(), plane); err != nil {
				return err
			}
			return handler(srv, stream)
		}),
	}
}

// admit refuses a caller whose certificate names a role the plane does not
// admit. The handshake has already checked the chain and the network; mtls
// has already refused a caller without a certificate.
func (s *listenSecurity) admit(ctx context.Context, plane string) error {
	p := transport.PeerFromContext(ctx)
	err := admitPeer(p, plane, s.mode(plane))
	result := "ok"
	if err != nil {
		result = "denied"
	}
	s.rpcs.WithLabelValues(plane, p.Security(), p.RoleLabel(), result).Inc()
	return err
}

func admitPeer(p transport.Peer, plane string, mode transport.Mode) error {
	if !p.HasIdentity {
		if mode == transport.ModeMTLS {
			// Unreachable through the listener; kept so a wiring mistake
			// fails closed.
			return status.Errorf(codes.Unauthenticated, "%s plane requires a client certificate", plane)
		}
		return nil
	}
	for _, role := range planeRoles[plane] {
		if p.Identity.Role == role {
			return nil
		}
	}
	return status.Errorf(codes.PermissionDenied, "%s plane does not admit %s (role %q)", plane, p.Identity, p.Identity.Role)
}

// peerConnKey carries the peer plane's connection into each request.
type peerConnKey struct{}

// peerHTTP prepares the peer plane's HTTP server: the connection reaches
// each request's context, and every request is admitted by the caller's
// certificate as on the gRPC planes (da only). Unchanged when the plane is
// off.
func (s *listenSecurity) peerHTTP(server *http.Server) {
	if s.mode("peer") == transport.ModeOff {
		return
	}
	next := server.Handler
	server.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		return context.WithValue(ctx, peerConnKey{}, conn)
	}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := peerFromRequest(r)
		err := admitPeer(p, "peer", s.mode("peer"))
		result := "ok"
		if err != nil {
			result = "denied"
		}
		s.rpcs.WithLabelValues("peer", p.Security(), p.RoleLabel(), result).Inc()
		if err != nil {
			code := http.StatusForbidden
			if status.Code(err) == codes.Unauthenticated {
				code = http.StatusUnauthorized
			}
			http.Error(w, status.Convert(err).Message(), code)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// peerFromRequest describes the caller of a peer-plane request from the
// connection the listener delivered.
func peerFromRequest(r *http.Request) transport.Peer {
	conn, _ := r.Context().Value(peerConnKey{}).(*transport.Conn)
	if conn == nil {
		return transport.Peer{}
	}
	p := transport.Peer{Addr: conn.RemoteAddr()}
	if state, ok := conn.TLSState(); ok {
		p.TLS = true
		p.Identity, p.HasIdentity = transport.PeerIdentityFromState(state)
	}
	return p
}

// peerClientTLS is the peer client's TLS config with --peer-tls-dial=tls,
// else nil (plain HTTP). Replicas dial each other by pod IP, which no
// certificate names, so the owner is verified by identity, the SPIFFE way:
// the chain against the CA bundle current at the handshake, server-auth
// usage, and exactly one da identity of the network. It presents this
// store's own da certificate.
func (s *listenSecurity) peerClientTLS() *tls.Config {
	if s == nil || !s.peerDialTLS {
		return nil
	}
	expect := transport.Expect{NetworkID: s.network, Roles: []transport.Role{transport.RoleDA}}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		// Verified in VerifyConnection, against the current bundle and
		// without a host name.
		InsecureSkipVerify: true,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			if cert := s.reloader.Certificate(); cert != nil {
				return cert, nil
			}
			return &tls.Certificate{}, nil
		},
		VerifyConnection: func(cs tls.ConnectionState) error {
			return verifyPeerOwner(cs, s.reloader.Pool(), expect)
		},
	}
}

func verifyPeerOwner(cs tls.ConnectionState, roots *x509.CertPool, expect transport.Expect) error {
	if len(cs.PeerCertificates) == 0 {
		return errors.New("peer TLS: owner presented no certificate")
	}
	inter := x509.NewCertPool()
	for _, cert := range cs.PeerCertificates[1:] {
		inter.AddCert(cert)
	}
	leaf := cs.PeerCertificates[0]
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots: roots, Intermediates: inter,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return fmt.Errorf("peer TLS: verify owner certificate: %w", err)
	}
	id, err := transport.IdentityFromCert(leaf)
	if err != nil {
		return fmt.Errorf("peer TLS: %w", err)
	}
	if err := expect.Check(id); err != nil {
		return fmt.Errorf("peer TLS: %w", err)
	}
	return nil
}
