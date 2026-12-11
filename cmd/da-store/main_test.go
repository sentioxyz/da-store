package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	blobmem "github.com/sentioxyz/da-store/da/blob/mem"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestDefaultConfigMatchesDesign(t *testing.T) {
	cfg := defaultConfig()
	if cfg.DataListenAddr != ":9001" || cfg.ControlListenAddr != ":9002" {
		t.Fatalf("listen defaults = %q / %q", cfg.DataListenAddr, cfg.ControlListenAddr)
	}
	want := struct {
		inline, chunk, payload, lease uint64
		batch, putGlobal, putPeer     uint32
		fetchGlobal, fetchPeer        uint32
		fetchBudget, idle, total      time.Duration
	}{
		inline:      2 << 20,
		chunk:       256 << 10,
		payload:     256 << 20,
		lease:       600_000,
		batch:       1024,
		putGlobal:   32,
		putPeer:     8,
		fetchGlobal: 64,
		fetchPeer:   16,
		fetchBudget: 30 * time.Second,
		idle:        45 * time.Second,
		total:       15 * time.Minute,
	}
	got := cfg.Limits
	if got.MaxInlineBytes != want.inline || got.MaxChunkBytes != want.chunk ||
		got.MaxPayloadBytes != want.payload || got.IngestLeaseMS != want.lease ||
		got.MaxBatchRefs != want.batch || got.MaxConcurrentPutsGlobal != want.putGlobal ||
		got.MaxConcurrentPutsPeer != want.putPeer || got.MaxConcurrentFetchGlobal != want.fetchGlobal ||
		got.MaxConcurrentFetchPeer != want.fetchPeer || got.FetchSpecBudget != want.fetchBudget ||
		got.PutNoProgressTimeout != want.idle ||
		got.PutMaxDuration != want.total {
		t.Fatalf("limits = %+v, want %+v", got, want)
	}
}

func TestConfigUsesEnvironmentThenFlagOverrides(t *testing.T) {
	environment := map[string]string{
		"DA_STORE_PAYLOAD_BUCKET":           "env-payload",
		"DA_STORE_CONTROL_BUCKET":           "env-control",
		"GOOGLE_CLOUD_PROJECT":              "env-project",
		"GOOGLE_APPLICATION_CREDENTIALS":    "/env/credentials.json",
		"DA_STORE_DATA_LISTEN_ADDR":         "127.0.0.1:11001",
		"DA_STORE_MAX_INLINE_BYTES":         "4096",
		"DA_STORE_MAX_BATCH_REFS":           "17",
		"DA_STORE_PUT_NO_PROGRESS_TIMEOUT":  "12s",
		"DA_STORE_FETCH_SPEC_BUDGET":        "9s",
		"DA_STORE_MAX_CONCURRENT_PUTS_PEER": "3",
	}
	lookup := func(name string) (string, bool) {
		value, ok := environment[name]
		return value, ok
	}
	cfg, err := parseConfig([]string{
		"--payload-bucket=flag-payload",
		"--data-listen-addr=127.0.0.1:12001",
		"--max-inline-bytes=8192",
		"--fetch-spec-budget=7s",
	}, lookup, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PayloadBucket != "flag-payload" || cfg.ControlBucket != "env-control" ||
		cfg.GCSProject != "env-project" || cfg.GCSCredentials != "/env/credentials.json" ||
		cfg.DataListenAddr != "127.0.0.1:12001" || cfg.Limits.MaxInlineBytes != 8192 ||
		cfg.Limits.MaxBatchRefs != 17 || cfg.Limits.FetchSpecBudget != 7*time.Second ||
		cfg.Limits.PutNoProgressTimeout != 12*time.Second ||
		cfg.Limits.MaxConcurrentPutsPeer != 3 {
		t.Fatalf("parsed config did not honor env/flag precedence: %+v", cfg)
	}
}

func TestStartupInvariants(t *testing.T) {
	logger := log.New(io.Discard, "", 0)
	t.Run("enforcement on without authorities", func(t *testing.T) {
		cfg := defaultConfig()
		cfg.Dev = true
		cfg.DataListenAddr = "127.0.0.1:0"
		cfg.Enforcement = "on"
		if _, err := start(context.Background(), cfg, logger); err == nil || !strings.Contains(err.Error(), "--release-authority-addresses") {
			t.Fatalf("start enforcement=on: %v, want a refusal naming --release-authority-addresses", err)
		}
	})
	t.Run("same bucket", func(t *testing.T) {
		cfg := defaultConfig()
		cfg.PayloadBucket = "same-bucket"
		cfg.ControlBucket = "same-bucket"
		cfg.DataListenAddr = "127.0.0.1:0"
		cfg.ControlListenAddr = "127.0.0.1:0"
		if _, err := start(context.Background(), cfg, logger); err == nil {
			t.Fatal("start accepted one bucket for both planes")
		}
	})
}

func TestAdvertisedInlineLimitFitsGRPCTransport(t *testing.T) {
	cfg := defaultConfig()
	cfg.Limits.MaxInlineBytes = (4 << 20) + 1024
	cfg.Limits.MaxPayloadBytes = cfg.Limits.MaxInlineBytes
	service, err := storegrpc.New(blobmem.New(), storegrpc.Config{Limits: cfg.Limits})
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(16 << 20)
	grpcServer := newDevGRPCServer(cfg.Limits)
	service.Register(grpcServer)
	go func() { _ = grpcServer.Serve(listener) }()
	defer grpcServer.Stop()
	defer listener.Close()

	connection, err := grpc.NewClient(
		"passthrough:///advertised-inline-limit",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	payload := bytes.Repeat([]byte("x"), int(cfg.Limits.MaxInlineBytes))
	digest := sha256.Sum256(payload)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := pb.NewPayloadStoreClient(connection).PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{
		Header: &pb.PutPayloadHeader{
			PayloadHash:   "0x" + hex.EncodeToString(digest[:]),
			PayloadLength: uint64(len(payload)),
		},
		Payload: payload,
	})
	if err != nil {
		t.Fatalf("PutPayloadInline at advertised max = %v, want transport success", err)
	}
	if result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("PutPayloadInline at advertised max = %+v, want OK", result)
	}
}

func dialBufconn(t *testing.T, listener *bufconn.Listener) *grpc.ClientConn {
	t.Helper()
	connection, err := grpc.NewClient(
		"passthrough:///transport-limits",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return connection
}

// TestDefaultLimitsInlineOverageIsCodedNotTransportError pins the
// result-code convention at the shipped defaults: a 3 MiB inline put (over
// the 2 MiB inline limit) must reach the handler and earn the coded
// INLINE_LIMIT_EXCEEDED — not die at the transport with RESOURCE_EXHAUSTED
// because the receive cap shrank below gRPC's 4 MiB default.
func TestDefaultLimitsInlineOverageIsCodedNotTransportError(t *testing.T) {
	cfg := defaultConfig()
	service, err := storegrpc.New(blobmem.New(), storegrpc.Config{Limits: cfg.Limits})
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(16 << 20)
	grpcServer := newDataPlaneGRPCServer(cfg.Limits, nil)
	pb.RegisterPayloadStoreServer(grpcServer, service)
	go func() { _ = grpcServer.Serve(listener) }()
	defer grpcServer.Stop()
	defer listener.Close()

	payload := bytes.Repeat([]byte("y"), 3<<20)
	digest := sha256.Sum256(payload)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := pb.NewPayloadStoreClient(dialBufconn(t, listener)).PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{
		Header: &pb.PutPayloadHeader{
			PayloadHash:   "0x" + hex.EncodeToString(digest[:]),
			PayloadLength: uint64(len(payload)),
		},
		Payload: payload,
	})
	if err != nil {
		t.Fatalf("3 MiB inline put failed at the transport: %v; want coded INLINE_LIMIT_EXCEEDED", err)
	}
	if result.GetCode() != pb.PutCode_PUT_CODE_INLINE_LIMIT_EXCEEDED {
		t.Fatalf("3 MiB inline put = %+v, want INLINE_LIMIT_EXCEEDED", result)
	}
}

// TestAdvertisedBatchLimitFitsTransportBothPlanes pins that a
// max_batch_refs-sized batch fits the transport on BOTH planes: StatPayloads
// on the data plane and PinPayloads on the control plane.
func TestAdvertisedBatchLimitFitsTransportBothPlanes(t *testing.T) {
	cfg := defaultConfig()
	cfg.Limits.MaxBatchRefs = 60_000
	service, err := storegrpc.New(blobmem.New(), storegrpc.Config{Limits: cfg.Limits})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("batch-transport"))
	ref := "da1:sha256:" + hex.EncodeToString(digest[:]) + ":15"
	refs := make([]string, cfg.Limits.MaxBatchRefs)
	for index := range refs {
		refs[index] = ref
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dataListener := bufconn.Listen(16 << 20)
	dataServer := newDataPlaneGRPCServer(cfg.Limits, nil)
	pb.RegisterPayloadStoreServer(dataServer, service)
	go func() { _ = dataServer.Serve(dataListener) }()
	defer dataServer.Stop()
	defer dataListener.Close()
	stats, err := pb.NewPayloadStoreClient(dialBufconn(t, dataListener)).StatPayloads(ctx, &pb.StatPayloadsRequest{PayloadRefs: refs})
	if err != nil {
		t.Fatalf("max-batch StatPayloads failed at the transport: %v", err)
	}
	if len(stats.GetStats()) != len(refs) {
		t.Fatalf("stat results = %d, want %d", len(stats.GetStats()), len(refs))
	}

	controlListener := bufconn.Listen(16 << 20)
	controlServer := newControlPlaneGRPCServer(cfg.Limits, nil)
	pb.RegisterPayloadLifecycleServer(controlServer, service)
	go func() { _ = controlServer.Serve(controlListener) }()
	defer controlServer.Stop()
	defer controlListener.Close()
	pinned, err := pb.NewPayloadLifecycleClient(dialBufconn(t, controlListener)).PinPayloads(ctx, &pb.PinPayloadsRequest{
		Key:         &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "transport"},
		PayloadRefs: refs,
	})
	if err != nil {
		t.Fatalf("max-batch PinPayloads failed at the control-plane transport: %v", err)
	}
	if len(pinned.GetResults()) != len(refs) {
		t.Fatalf("pin results = %d, want %d", len(pinned.GetResults()), len(refs))
	}
}

// TestOpenBackendsAcceptsQuotaProject regression-tests the --gcs-project
// startup path: option.WithQuotaProject is rejected by the storage SDK's
// internal HTTP client, so the quota project must reach credential detection
// via GOOGLE_CLOUD_QUOTA_PROJECT instead.
func TestOpenBackendsAcceptsQuotaProject(t *testing.T) {
	t.Setenv("GOOGLE_CLOUD_QUOTA_PROJECT", "") // restore the caller's value afterwards
	cfg := defaultConfig()
	cfg.PayloadBucket = "quota-payload"
	cfg.ControlBucket = "quota-control"
	cfg.GCSProject = "quota-project"
	cfg.GCSCredentials = writeThrowawayServiceAccount(t)
	opened, err := openBackends(context.Background(), cfg)
	if err != nil {
		t.Fatalf("openBackends with --gcs-project = %v; want client construction to succeed", err)
	}
	_ = opened.close()
	if got := os.Getenv("GOOGLE_CLOUD_QUOTA_PROJECT"); got != "quota-project" {
		t.Fatalf("quota project env = %q, want %q", got, "quota-project")
	}
}

func writeThrowawayServiceAccount(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	account, err := json.Marshal(map[string]string{
		"type":           "service_account",
		"project_id":     "quota-project-test",
		"private_key_id": "throwaway",
		"private_key":    string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"client_email":   "throwaway@quota-project-test.iam.gserviceaccount.com",
		"client_id":      "0",
		"token_uri":      "https://oauth2.googleapis.com/token",
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "service-account.json")
	if err := os.WriteFile(path, account, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDevModeSmokePutFetchAndShutdown(t *testing.T) {
	cfg := defaultConfig()
	cfg.Dev = true
	cfg.DataListenAddr = "127.0.0.1:0"
	logger := log.New(io.Discard, "", 0)
	running, err := start(context.Background(), cfg, logger)
	if errors.Is(err, syscall.EPERM) {
		t.Skipf("host sandbox forbids loopback listeners: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	shutdown := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := running.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}
	defer shutdown()
	if running.DataAddr() != running.ControlAddr() {
		t.Fatalf("dev listeners are not shared: data=%s control=%s", running.DataAddr(), running.ControlAddr())
	}

	connection, err := grpc.NewClient(
		running.DataAddr(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := pb.NewPayloadStoreClient(connection)
	payload := []byte("stage-4 dev-mode smoke payload")
	digest := sha256.Sum256(payload)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	put, err := client.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{
		Header: &pb.PutPayloadHeader{
			PayloadHash:   "0x" + hex.EncodeToString(digest[:]),
			PayloadLength: uint64(len(payload)),
		},
		Payload: payload,
	})
	if err != nil {
		t.Fatal(err)
	}
	if put.GetCode() != pb.PutCode_PUT_CODE_OK || put.GetPayloadRef() == "" {
		t.Fatalf("put result = %+v", put)
	}

	fetch, err := client.FetchPayloads(ctx, &pb.FetchPayloadsRequest{
		Specs: []*pb.FetchSpec{{PayloadRef: put.GetPayloadRef()}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var fetched bytes.Buffer
	var end *pb.FetchEnd
	for {
		frame, err := fetch.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if data := frame.GetData(); data != nil {
			fetched.Write(data.GetChunk())
		}
		if frame.GetEnd() != nil {
			end = frame.GetEnd()
		}
	}
	if end == nil || end.GetCode() != pb.FetchCode_FETCH_CODE_OK ||
		end.GetServedLength() != uint64(len(payload)) || !bytes.Equal(fetched.Bytes(), payload) {
		t.Fatalf("fetch end=%+v payload=%q", end, fetched.Bytes())
	}

	// Dev registers the control service on the same real connection.
	lifecycle := pb.NewPayloadLifecycleClient(connection)
	pinned, err := lifecycle.PinPayloads(ctx, &pb.PinPayloadsRequest{
		Key: &pb.PinKey{
			HolderId: "dev-smoke",
			Purpose:  pb.PinPurpose_PIN_PURPOSE_ARCHIVE,
			ScopeKey: "one",
		},
		PayloadRefs: []string{put.GetPayloadRef()},
	})
	if err != nil || len(pinned.GetResults()) != 1 || pinned.GetResults()[0].GetCode() != pb.PinCode_PIN_CODE_OK {
		t.Fatalf("pin result=%+v error=%v", pinned, err)
	}

	if err := connection.Close(); err != nil {
		t.Fatal(err)
	}
	shutdown()
}

func TestS3ConfigFromEnvironmentAndFlags(t *testing.T) {
	environment := map[string]string{
		"DA_STORE_STORAGE_BACKEND":      "s3",
		"DA_STORE_S3_ENDPOINT":          "https://account.r2.cloudflarestorage.com",
		"DA_STORE_S3_ACCESS_KEY_ID":     "env-key-id",
		"DA_STORE_S3_SECRET_ACCESS_KEY": "env-secret",
		"DA_STORE_PAYLOAD_BUCKET":       "env-payload",
		"DA_STORE_CONTROL_BUCKET":       "env-control",
		"DA_STORE_S3_REGION":            "env-region",
	}
	lookup := func(name string) (string, bool) {
		value, ok := environment[name]
		return value, ok
	}
	cfg, err := parseConfig([]string{"--s3-region=auto"}, lookup, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.StorageBackend != backendS3 || cfg.S3Endpoint != "https://account.r2.cloudflarestorage.com" ||
		cfg.S3AccessKeyID != "env-key-id" || cfg.S3SecretAccessKey != "env-secret" || cfg.S3Region != "auto" {
		t.Fatalf("parsed s3 config = %+v", cfg)
	}
	if err := cfg.validate(); err != nil {
		t.Fatalf("validate = %v", err)
	}
	opened, err := openBackends(context.Background(), cfg)
	if err != nil {
		t.Fatalf("openBackends = %v", err)
	}
	_ = opened.close()
}

func TestDefaultStorageBackendIsGCS(t *testing.T) {
	if cfg := defaultConfig(); cfg.StorageBackend != backendGCS || cfg.S3Region != "auto" {
		t.Fatalf("default backend = %q, region = %q", cfg.StorageBackend, cfg.S3Region)
	}
}

func TestS3StartupValidation(t *testing.T) {
	valid := func() config {
		cfg := defaultConfig()
		cfg.StorageBackend = backendS3
		cfg.PayloadBucket = "payload"
		cfg.ControlBucket = "control"
		cfg.S3Endpoint = "https://account.r2.cloudflarestorage.com"
		cfg.S3AccessKeyID = "key-id"
		cfg.S3SecretAccessKey = "secret"
		return cfg
	}
	if err := valid().validate(); err != nil {
		t.Fatalf("valid s3 config rejected: %v", err)
	}
	cases := map[string]func(*config){
		"unknown backend":        func(cfg *config) { cfg.StorageBackend = "r2" },
		"missing endpoint":       func(cfg *config) { cfg.S3Endpoint = "" },
		"relative endpoint":      func(cfg *config) { cfg.S3Endpoint = "account.r2.cloudflarestorage.com" },
		"plaintext remote":       func(cfg *config) { cfg.S3Endpoint = "http://account.r2.cloudflarestorage.com" },
		"missing access key":     func(cfg *config) { cfg.S3AccessKeyID = "" },
		"missing secret key":     func(cfg *config) { cfg.S3SecretAccessKey = "" },
		"same bucket for both":   func(cfg *config) { cfg.ControlBucket = cfg.PayloadBucket },
		"missing payload bucket": func(cfg *config) { cfg.PayloadBucket = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := valid()
			mutate(&cfg)
			if err := cfg.validate(); err == nil {
				t.Fatalf("validate accepted %s: %+v", name, cfg)
			}
		})
	}
	for _, endpoint := range []string{"http://127.0.0.1:9000", "http://localhost:4566", "http://[::1]:9000"} {
		cfg := valid()
		cfg.S3Endpoint = endpoint
		if err := cfg.validate(); err != nil {
			t.Fatalf("loopback plaintext endpoint %s rejected: %v", endpoint, err)
		}
	}
}

// TestS3BackendSmoke starts the production (two-plane) server on the s3
// backend and runs put, fetch and pin through it. It needs a real endpoint
// and runs only when DA_S3_TEST_ENDPOINT is set (see da/internal/s3test).
// The payload and pin scope are random: the store writes at the bucket
// root, and a locked test bucket keeps every object.
func TestS3BackendSmoke(t *testing.T) {
	endpoint := os.Getenv("DA_S3_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("DA_S3_TEST_ENDPOINT not set")
	}
	cfg := defaultConfig()
	cfg.StorageBackend = backendS3
	cfg.S3Endpoint = endpoint
	// Like s3test.Real: a plaintext test endpoint, such as an in-cluster
	// object store, is accepted.
	cfg.S3AllowHTTP = strings.HasPrefix(endpoint, "http://")
	if region := os.Getenv("DA_S3_TEST_REGION"); region != "" {
		cfg.S3Region = region
	}
	cfg.S3AccessKeyID = os.Getenv("DA_S3_TEST_ACCESS_KEY_ID")
	cfg.S3SecretAccessKey = os.Getenv("DA_S3_TEST_SECRET_ACCESS_KEY")
	cfg.PayloadBucket = os.Getenv("DA_S3_TEST_PAYLOAD_BUCKET")
	cfg.ControlBucket = os.Getenv("DA_S3_TEST_CONTROL_BUCKET")
	cfg.DataListenAddr = "127.0.0.1:0"
	cfg.ControlListenAddr = "127.0.0.1:0"
	running, err := start(context.Background(), cfg, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := running.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}()

	dial := func(address string) *grpc.ClientConn {
		connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = connection.Close() })
		return connection
	}
	client := pb.NewPayloadStoreClient(dial(running.DataAddr()))
	lifecycle := pb.NewPayloadLifecycleClient(dial(running.ControlAddr()))

	payload := make([]byte, 4096)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	header := &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(digest[:]), PayloadLength: uint64(len(payload))}
	put, err := client.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: header, Payload: payload})
	if err != nil || put.GetCode() != pb.PutCode_PUT_CODE_OK || put.GetPayloadRef() == "" {
		t.Fatalf("put = %+v, %v", put, err)
	}
	again, err := client.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: header, Payload: payload})
	if err != nil || again.GetCode() != pb.PutCode_PUT_CODE_OK || again.GetPayloadRef() != put.GetPayloadRef() {
		t.Fatalf("idempotent re-put = %+v, %v", again, err)
	}

	fetch, err := client.FetchPayloads(ctx, &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{{PayloadRef: put.GetPayloadRef()}}})
	if err != nil {
		t.Fatal(err)
	}
	var fetched bytes.Buffer
	var end *pb.FetchEnd
	for {
		frame, err := fetch.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if data := frame.GetData(); data != nil {
			fetched.Write(data.GetChunk())
		}
		if frame.GetEnd() != nil {
			end = frame.GetEnd()
		}
	}
	if end == nil || end.GetCode() != pb.FetchCode_FETCH_CODE_OK || !bytes.Equal(fetched.Bytes(), payload) {
		t.Fatalf("fetch end=%+v, %d bytes", end, fetched.Len())
	}

	key := &pb.PinKey{HolderId: "s3-smoke", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: hex.EncodeToString(digest[:8])}
	pinned, err := lifecycle.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: key, PayloadRefs: []string{put.GetPayloadRef()}})
	if err != nil || len(pinned.GetResults()) != 1 || pinned.GetResults()[0].GetCode() != pb.PinCode_PIN_CODE_OK {
		t.Fatalf("pin = %+v, %v", pinned, err)
	}
	if _, err := lifecycle.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: key}); err != nil {
		t.Fatalf("release: %v", err)
	}
}
