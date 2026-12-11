package main

import (
	"context"
	"io"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/arbiter-core/transport"
	"github.com/sentioxyz/arbiter-core/transport/transporttest"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	blobmem "github.com/sentioxyz/da-store/da/blob/mem"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const tlsTestNetwork = "devnet-tls"

func identity(network string, role transport.Role, id string) transport.Identity {
	return transport.Identity{NetworkID: network, Role: role, ID: id}
}

// tlsPlanes serves both planes over TLS on loopback with the given modes and
// returns their addresses and the metrics registry.
func tlsPlanes(t *testing.T, ca *transporttest.CA, dataMode, controlMode transport.Mode) (string, string, *prometheus.Registry) {
	t.Helper()
	files := transporttest.Node(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-0"))
	cfg := defaultConfig()
	cfg.DataTLSMode = string(dataMode)
	cfg.ControlTLSMode = string(controlMode)
	cfg.ListenTLSCertFile, cfg.ListenTLSKeyFile, cfg.ListenTLSCAFile = files.CertFile, files.KeyFile, files.CAFile
	cfg.ListenTLSNetworkID = tlsTestNetwork
	if err := cfg.validateListenTLS(); err != nil {
		t.Fatal(err)
	}
	registry := prometheus.NewRegistry()
	security, err := newListenSecurity(cfg, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	if err := security.register(registry); err != nil {
		t.Fatal(err)
	}
	service, err := storegrpc.New(blobmem.New(), storegrpc.Config{Limits: cfg.Limits, PinStore: ctlmem.New()})
	if err != nil {
		t.Fatal(err)
	}
	dataListener, err := listenPlane(security, "data", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	controlListener, err := listenPlane(security, "control", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dataServer := newDataPlaneGRPCServer(cfg.Limits, security)
	controlServer := newControlPlaneGRPCServer(cfg.Limits, security)
	pb.RegisterPayloadStoreServer(dataServer, service)
	pb.RegisterPayloadLifecycleServer(controlServer, service)
	go func() { _ = dataServer.Serve(dataListener) }()
	go func() { _ = controlServer.Serve(controlListener) }()
	t.Cleanup(func() {
		dataServer.Stop()
		controlServer.Stop()
	})
	return dataListener.Addr().String(), controlListener.Addr().String(), registry
}

// clientCreds are TLS credentials presenting id's certificate (none when id
// is nil) and expecting the store's da identity.
func clientCreds(t *testing.T, ca *transporttest.CA, id *transport.Identity) credentials.TransportCredentials {
	t.Helper()
	var files transport.Files
	if id != nil {
		files = transporttest.Node(t, ca, *id)
	} else {
		files = transporttest.Write(t, t.TempDir(), transporttest.Issued{}, ca)
	}
	cc := transport.ClientConfig{CAFile: files.CAFile, CertFile: files.CertFile, KeyFile: files.KeyFile, NetworkID: tlsTestNetwork, ServerName: "localhost"}
	reloader, err := cc.NewClientReloader(transport.ReloaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	creds, err := cc.Credentials(reloader, transport.Expect{Roles: []transport.Role{transport.RoleDA}})
	if err != nil {
		t.Fatal(err)
	}
	return creds
}

func dialWith(t *testing.T, addr string, creds credentials.TransportCredentials) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func callCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func pinOnce(ctx context.Context, conn *grpc.ClientConn) error {
	_, err := pb.NewPayloadLifecycleClient(conn).PinPayloads(ctx, &pb.PinPayloadsRequest{
		Key: &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "tls"},
	})
	return err
}

func limitsOnce(ctx context.Context, conn *grpc.ClientConn) error {
	_, err := pb.NewPayloadStoreClient(conn).GetStoreLimits(ctx, &pb.GetStoreLimitsRequest{})
	return err
}

func streamFetchOnce(ctx context.Context, conn *grpc.ClientConn) error {
	stream, err := pb.NewPayloadStoreClient(conn).FetchPayloads(ctx, &pb.FetchPayloadsRequest{})
	if err != nil {
		return err
	}
	for {
		if _, err := stream.Recv(); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

// reachedHandler reports any outcome other than a transport or role refusal: the
// handler ran (a malformed request may still fail validation).
func reachedHandler(err error) bool {
	switch status.Code(err) {
	case codes.PermissionDenied, codes.Unauthenticated, codes.Unavailable:
		return false
	}
	return true
}

func TestControlPlaneMTLSAdmitsOnlyVoters(t *testing.T) {
	ca := transporttest.NewCA(t, "network")
	_, controlAddr, registry := tlsPlanes(t, ca, transport.ModeOff, transport.ModeMTLS)

	voter := identity(tlsTestNetwork, transport.RoleVoter, "voter-0")
	if err := pinOnce(callCtx(t), dialWith(t, controlAddr, clientCreds(t, ca, &voter))); !reachedHandler(err) {
		t.Fatalf("voter PinPayloads = %v, want it to reach the handler", err)
	}

	snode := identity(tlsTestNetwork, transport.RoleSNode, "indexer-a")
	if err := pinOnce(callCtx(t), dialWith(t, controlAddr, clientCreds(t, ca, &snode))); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("snode PinPayloads = %v, want PermissionDenied", err)
	}

	if err := pinOnce(callCtx(t), dialWith(t, controlAddr, clientCreds(t, ca, nil))); status.Code(err) != codes.Unavailable {
		t.Fatalf("certificate-less PinPayloads = %v, want Unavailable (handshake refused)", err)
	}

	if err := pinOnce(callCtx(t), dialWith(t, controlAddr, insecure.NewCredentials())); status.Code(err) != codes.Unavailable {
		t.Fatalf("plaintext PinPayloads = %v, want Unavailable", err)
	}

	foreign := identity("other-network", transport.RoleVoter, "voter-0")
	if err := pinOnce(callCtx(t), dialWith(t, controlAddr, clientCreds(t, ca, &foreign))); status.Code(err) != codes.Unavailable {
		t.Fatalf("other-network voter PinPayloads = %v, want Unavailable (handshake refused)", err)
	}

	stranger := transporttest.NewCA(t, "stranger")
	if err := pinOnce(callCtx(t), dialWith(t, controlAddr, clientCreds(t, stranger, &voter))); status.Code(err) != codes.Unavailable {
		t.Fatalf("voter of an unknown CA PinPayloads = %v, want Unavailable", err)
	}

	for _, c := range []struct{ role, result string }{{"voter", "ok"}, {"snode", "denied"}} {
		labels := map[string]string{"plane": "control", "security": "tls", "role": c.role, "result": c.result}
		if got := sumMetric(t, registry, "da_store_transport_rpcs_total", labels); got != 1 {
			t.Errorf("da_store_transport_rpcs_total%v = %v, want 1", labels, got)
		}
	}
	if got := sumMetric(t, registry, "da_store_listener_refused_total", map[string]string{"plane": "control", "reason": "plaintext"}); got < 1 {
		t.Errorf("plaintext refusals on control = %v, want at least 1", got)
	}
}

func TestDataPlaneDualAdmitsPlaintextAndDataRoles(t *testing.T) {
	ca := transporttest.NewCA(t, "network")
	dataAddr, controlAddr, registry := tlsPlanes(t, ca, transport.ModeDual, transport.ModeOff)

	if err := limitsOnce(callCtx(t), dialWith(t, dataAddr, insecure.NewCredentials())); err != nil {
		t.Fatalf("plaintext GetStoreLimits on dual = %v", err)
	}
	if err := limitsOnce(callCtx(t), dialWith(t, dataAddr, clientCreds(t, ca, nil))); err != nil {
		t.Fatalf("anonymous TLS GetStoreLimits on dual = %v", err)
	}
	for _, role := range []transport.Role{transport.RoleSNode, transport.RoleMember, transport.RoleVerifier, transport.RoleVoter, transport.RoleObserver} {
		id := identity(tlsTestNetwork, role, "n-0")
		conn := dialWith(t, dataAddr, clientCreds(t, ca, &id))
		if err := limitsOnce(callCtx(t), conn); err != nil {
			t.Fatalf("%s GetStoreLimits = %v", role, err)
		}
		if err := streamFetchOnce(callCtx(t), conn); !reachedHandler(err) {
			t.Fatalf("%s FetchPayloads = %v, want it to reach the handler", role, err)
		}
	}
	operator := identity(tlsTestNetwork, transport.RoleOperator, "ops")
	conn := dialWith(t, dataAddr, clientCreds(t, ca, &operator))
	if err := limitsOnce(callCtx(t), conn); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("operator GetStoreLimits = %v, want PermissionDenied", err)
	}
	if err := streamFetchOnce(callCtx(t), conn); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("operator FetchPayloads = %v, want PermissionDenied (stream interceptor)", err)
	}

	// The control plane stays plaintext: off is the old behaviour.
	if err := pinOnce(callCtx(t), dialWith(t, controlAddr, insecure.NewCredentials())); !reachedHandler(err) {
		t.Fatalf("plaintext PinPayloads on an off control plane = %v", err)
	}

	if got := sumMetric(t, registry, "da_store_listener_connections_total", map[string]string{"plane": "data", "kind": "plaintext"}); got < 1 {
		t.Errorf("plaintext connections on data = %v, want at least 1", got)
	}
	if got := sumMetric(t, registry, "da_store_transport_rpcs_total", map[string]string{"plane": "data", "security": "plaintext", "role": "anonymous", "result": "ok"}); got != 1 {
		t.Errorf("anonymous plaintext data RPCs = %v, want 1", got)
	}
}

func TestDataPlaneTLSRefusesPlaintext(t *testing.T) {
	ca := transporttest.NewCA(t, "network")
	dataAddr, _, _ := tlsPlanes(t, ca, transport.ModeTLS, transport.ModeTLS)
	if err := limitsOnce(callCtx(t), dialWith(t, dataAddr, insecure.NewCredentials())); status.Code(err) != codes.Unavailable {
		t.Fatalf("plaintext GetStoreLimits on tls = %v, want Unavailable", err)
	}
	if err := limitsOnce(callCtx(t), dialWith(t, dataAddr, clientCreds(t, ca, nil))); err != nil {
		t.Fatalf("anonymous TLS GetStoreLimits on tls = %v", err)
	}
}

func TestAdmitPeerFailsClosedInMTLSWithoutIdentity(t *testing.T) {
	if err := admitPeer(transport.Peer{TLS: true}, "control", transport.ModeMTLS); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("admitPeer without identity in mtls = %v, want Unauthenticated", err)
	}
	if err := admitPeer(transport.Peer{}, "control", transport.ModeDual); err != nil {
		t.Fatalf("admitPeer anonymous in dual = %v", err)
	}
}

func TestListenTLSValidation(t *testing.T) {
	ca := transporttest.NewCA(t, "network")
	files := transporttest.Node(t, ca, identity(tlsTestNetwork, transport.RoleDA, "store-0"))
	full := func(c *config) {
		c.ListenTLSCertFile, c.ListenTLSKeyFile, c.ListenTLSCAFile = files.CertFile, files.KeyFile, files.CAFile
		c.ListenTLSNetworkID = tlsTestNetwork
	}
	cases := []struct {
		name  string
		edit  func(*config)
		error string
	}{
		{"default off", func(*config) {}, ""},
		{"unknown mode", func(c *config) { c.DataTLSMode = "strict" }, "--data-tls-mode"},
		{"unknown control mode", func(c *config) { c.ControlTLSMode = "on" }, "--control-tls-mode"},
		{"files without a mode", func(c *config) { full(c) }, "need --data-tls-mode, --control-tls-mode or --peer-tls-mode"},
		{"mtls without files", func(c *config) { c.ControlTLSMode = "mtls" }, "--listen-tls-cert-file"},
		{"mtls without CA", func(c *config) { full(c); c.ListenTLSCAFile = ""; c.ControlTLSMode = "mtls" }, "--listen-tls-ca-file"},
		{"mtls without network", func(c *config) { full(c); c.ListenTLSNetworkID = ""; c.ControlTLSMode = "mtls" }, "--listen-tls-network-id"},
		{"dev", func(c *config) { full(c); c.Dev = true; c.DataTLSMode = "tls" }, "--dev"},
		{"dual data, mtls control", func(c *config) { full(c); c.DataTLSMode = "dual"; c.ControlTLSMode = "mtls" }, ""},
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

func TestListenTLSFromEnvironment(t *testing.T) {
	env := map[string]string{
		"DA_STORE_DATA_TLS_MODE":         "dual",
		"DA_STORE_CONTROL_TLS_MODE":      "mtls",
		"DA_STORE_LISTEN_TLS_CERT_FILE":  "/tls/tls.crt",
		"DA_STORE_LISTEN_TLS_KEY_FILE":   "/tls/tls.key",
		"DA_STORE_LISTEN_TLS_CA_FILE":    "/tls/ca.crt",
		"DA_STORE_LISTEN_TLS_NETWORK_ID": "devnet2",
	}
	cfg, err := parseConfig([]string{"--data-tls-mode=tls"}, func(k string) (string, bool) { v, ok := env[k]; return v, ok }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DataTLSMode != "tls" || cfg.ControlTLSMode != "mtls" || cfg.ListenTLSCertFile != "/tls/tls.crt" ||
		cfg.ListenTLSKeyFile != "/tls/tls.key" || cfg.ListenTLSCAFile != "/tls/ca.crt" || cfg.ListenTLSNetworkID != "devnet2" {
		t.Fatalf("parsed TLS config = %+v", cfg)
	}
}

// sumMetric sums the samples of name whose labels include labels.
func sumMetric(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var sum float64
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
	metrics:
		for _, metric := range family.GetMetric() {
			got := map[string]string{}
			for _, pair := range metric.GetLabel() {
				got[pair.GetName()] = pair.GetValue()
			}
			for k, v := range labels {
				if got[k] != v {
					continue metrics
				}
			}
			sum += metric.GetCounter().GetValue()
		}
	}
	return sum
}
