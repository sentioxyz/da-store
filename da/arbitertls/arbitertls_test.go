package arbitertls

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// identityVectorsSHA256 pins testdata/identity_vectors.json, a byte-identical
// copy of arbiter-core's transport/testdata/identity_vectors.json, whose test
// pins the same digest. Change both repositories together.
const identityVectorsSHA256 = "1d27c840cbce00a7eb1463cc0aea4b4b844cae299d478f12747312e3aa34a055"

func TestVerifyVoterURIsVectors(t *testing.T) {
	raw, err := os.ReadFile("testdata/identity_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if got := hex.EncodeToString(sum[:]); got != identityVectorsSHA256 {
		t.Fatalf("identity_vectors.json sha256 = %s, pinned %s: copy arbiter-core's file and update both pins", got, identityVectorsSHA256)
	}
	var file struct {
		Vectors []struct {
			Name      string   `json:"name"`
			URIs      []string `json:"uris"`
			NetworkID string   `json:"network_id"`
			OK        bool     `json:"ok"`
			ID        string   `json:"id"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Vectors) < 20 {
		t.Fatalf("only %d vectors", len(file.Vectors))
	}
	for _, v := range file.Vectors {
		t.Run(v.Name, func(t *testing.T) {
			id, err := VerifyVoterURIs(v.URIs, v.NetworkID)
			if v.OK != (err == nil) {
				t.Fatalf("ok = %v, err = %v", v.OK, err)
			}
			if v.OK && (id.ID != v.ID || id.Role != "voter" || id.NetworkID != v.NetworkID) {
				t.Fatalf("identity = %+v", id)
			}
		})
	}
}

var serial int64

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newCA(t *testing.T) *testCA {
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	serial++
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	return &testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

func (ca *testCA) issue(t *testing.T, uri string) (certPEM, keyPEM []byte) {
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	serial++
	u, _ := url.Parse(uri)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, URIs: []*url.URL{u}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	kder, _ := x509.MarshalECPrivateKey(key)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder})
}

func write(t *testing.T, name string, b []byte) string {
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// startVoter serves gRPC health over TLS with a certificate naming uri.
func startVoter(t *testing.T, ca *testCA, uri string) (string, chan *x509.Certificate) {
	certPEM, keyPEM := ca.issue(t, uri)
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	clientCerts := make(chan *x509.Certificate, 8)
	cfg := &tls.Config{Certificates: []tls.Certificate{pair}, ClientCAs: pool, ClientAuth: tls.VerifyClientCertIfGiven, MinVersion: tls.VersionTLS13,
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) > 0 {
				clientCerts <- cs.PeerCertificates[0]
			}
			return nil
		}}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
	healthpb.RegisterHealthServer(g, health.NewServer())
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	return lis.Addr().String(), clientCerts
}

func check(t *testing.T, addr string, creds credentials.TransportCredentials) error {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	return err
}

func TestCredentialsVerifyTheVoter(t *testing.T) {
	ca, other := newCA(t), newCA(t)
	certPEM, keyPEM := ca.issue(t, "spiffe://sentio-network/devnet2/da/da-store")
	cfg := Config{CAFile: write(t, "ca.crt", ca.pem), CertFile: write(t, "tls.crt", certPEM), KeyFile: write(t, "tls.key", keyPEM), NetworkID: "devnet2"}
	creds, err := Credentials(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	addr, clientCerts := startVoter(t, ca, "spiffe://sentio-network/devnet2/voter/arbiter-0")
	if err := check(t, addr, creds); err != nil {
		t.Fatalf("voter: %v", err)
	}
	if got := <-clientCerts; len(got.URIs) != 1 || got.URIs[0].String() != "spiffe://sentio-network/devnet2/da/da-store" {
		t.Fatalf("store presented %v", got.URIs)
	}
	for name, uri := range map[string]string{
		"snode":         "spiffe://sentio-network/devnet2/snode/s1",
		"other network": "spiffe://sentio-network/mainnet/voter/arbiter-0",
	} {
		addr, _ := startVoter(t, ca, uri)
		if err := check(t, addr, creds); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	addr, _ = startVoter(t, other, "spiffe://sentio-network/devnet2/voter/arbiter-0")
	if err := check(t, addr, creds); err == nil {
		t.Fatal("voter from another CA accepted")
	}
}

func TestConfigValidate(t *testing.T) {
	for _, c := range []Config{{NetworkID: "n"}, {CAFile: "x"}, {CAFile: "x", NetworkID: "n", CertFile: "c"}} {
		if c.Validate() == nil {
			t.Fatalf("%+v validated", c)
		}
	}
	if _, err := Credentials(Config{CAFile: "/does/not/exist", NetworkID: "n"}, nil); err == nil {
		t.Fatal("missing CA file accepted")
	}
}
