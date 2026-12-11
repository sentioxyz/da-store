package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/prometheus/client_golang/prometheus"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/arbiterallowlist"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestWritePolicyDefaultsOffAndParses(t *testing.T) {
	cfg := defaultConfig()
	if cfg.WriteAuth != "off" || cfg.WriteQuota != "off" || cfg.WriteAllowlistFile != "" || cfg.WriteQuarantine != "off" {
		t.Fatalf("write policy defaults = %q %q %q", cfg.WriteAuth, cfg.WriteQuota, cfg.WriteAllowlistFile)
	}
	if cfg.WriteQuotaBytesBurst < cfg.Limits.MaxPayloadBytes {
		t.Fatal("default byte burst is below the default max payload")
	}
	environment := map[string]string{
		"DA_STORE_WRITE_AUTH":               "dry_run",
		"DA_STORE_WRITE_ALLOWLIST_FILE":     "/etc/da/allowlist.json",
		"DA_STORE_WRITE_QUOTA":              "dry_run",
		"DA_STORE_WRITE_QUOTA_PUTS_PER_SEC": "12.5",
		"DA_STORE_WRITE_QUOTA_BYTES_BURST":  "536870912",
		"DA_STORE_WRITE_ALLOWLIST_RELOAD":   "10s",
	}
	cfg, err := parseConfig([]string{"--write-auth=enforce", "--write-auth-max-skew=2m"}, func(name string) (string, bool) {
		value, ok := environment[name]
		return value, ok
	}, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WriteAuth != "enforce" || cfg.WriteAllowlistFile != "/etc/da/allowlist.json" || cfg.WriteQuota != "dry_run" ||
		cfg.WriteQuotaPutsPerSec != 12.5 || cfg.WriteQuotaBytesBurst != 512<<20 ||
		cfg.WriteAllowlistReload != 10*time.Second || cfg.WriteAuthMaxSkew != 2*time.Minute {
		t.Fatalf("parsed = %+v", cfg)
	}
}

func TestWritePolicyValidation(t *testing.T) {
	for name, mutate := range map[string]func(*config){
		"bad mode":                func(c *config) { c.WriteAuth = "on" },
		"auth without allowlist":  func(c *config) { c.WriteAuth = "dry_run" },
		"allowlist without auth":  func(c *config) { c.WriteAllowlistFile = "/x" },
		"quota without auth":      func(c *config) { c.WriteQuota = "dry_run" },
		"quota enforce, auth dry": func(c *config) { c.WriteAuth, c.WriteAllowlistFile, c.WriteQuota = "dry_run", "/x", "enforce" },
		"burst below max payload": func(c *config) {
			c.WriteAuth, c.WriteAllowlistFile, c.WriteQuota, c.WriteQuotaBytesBurst = "dry_run", "/x", "dry_run", 1
		},
		"zero put rate": func(c *config) {
			c.WriteAuth, c.WriteAllowlistFile, c.WriteQuota, c.WriteQuotaPutsPerSec = "dry_run", "/x", "dry_run", 0
		},
		"network id without auth": func(c *config) { c.WriteNetworkID = "n" },
		"arbiter without auth":    func(c *config) { c.WriteAllowlistArbiter = "a:1" },
		"file and arbiter": func(c *config) {
			c.WriteAuth, c.WriteAllowlistFile, c.WriteAllowlistArbiter, c.WriteNetworkID = "dry_run", "/x", "a:1", "n"
		},
		"arbiter without network": func(c *config) { c.WriteAuth, c.WriteAllowlistArbiter = "dry_run", "a:1" },
		"arbiter without an addr": func(c *config) { c.WriteAuth, c.WriteAllowlistArbiter, c.WriteNetworkID = "dry_run", " , ", "n" },
		"quarantine bad mode": func(c *config) {
			c.WriteAuth, c.WriteAllowlistArbiter, c.WriteNetworkID, c.WriteQuarantine = "enforce", "a:1", "n", "on"
		},
		"quarantine without auth": func(c *config) { c.WriteQuarantine = "dry_run" },
		"quarantine with a file":  func(c *config) { c.WriteAuth, c.WriteAllowlistFile, c.WriteQuarantine = "enforce", "/x", "dry_run" },
		"quarantine enforce, auth dry": func(c *config) {
			c.WriteAuth, c.WriteAllowlistArbiter, c.WriteNetworkID, c.WriteQuarantine = "dry_run", "a:1", "n", "enforce"
		},
		"arbiter zero max recv": func(c *config) {
			c.WriteAuth, c.WriteAllowlistArbiter, c.WriteNetworkID, c.WriteAllowlistArbiterMaxRecv = "dry_run", "a:1", "n", 0
		},
	} {
		cfg := defaultConfig()
		cfg.Dev = true
		mutate(&cfg)
		if err := cfg.validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestDevModeWriteAuthEnforceSmoke(t *testing.T) {
	key := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{9}, 32))
	allowlist := filepath.Join(t.TempDir(), "allowlist.json")
	if err := os.WriteFile(allowlist, []byte(`{"network_id":"smoke","writers":[{"indexer_id":3,"signer":"`+
		writeauth.Address(key.PubKey())+`","snode_node_id":"snode-c"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := defaultConfig()
	cfg.Dev = true
	cfg.DataListenAddr = "127.0.0.1:0"
	cfg.MetricsListenAddr = "127.0.0.1:0"
	cfg.WriteAuth = "enforce"
	cfg.WriteAllowlistFile = allowlist
	cfg.WriteQuota = "enforce"
	running, err := start(context.Background(), cfg, log.New(io.Discard, "", 0))
	if errors.Is(err, syscall.EPERM) {
		t.Skipf("host sandbox forbids loopback listeners: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = running.Shutdown(ctx)
	}()
	connection, err := grpc.NewClient(running.DataAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := pb.NewPayloadStoreClient(connection)
	payload := []byte("write auth smoke")
	digest := sha256.Sum256(payload)
	header := &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(digest[:]), PayloadLength: uint64(len(payload))}
	request := &pb.PutPayloadInlineRequest{Header: header, Payload: payload}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.PutPayloadInline(ctx, request); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("token-less put: %v, want UNAUTHENTICATED", err)
	}
	token, err := writeauth.Sign(key, writeauth.Claims{
		Purpose: writeauth.Purpose, NetworkID: "smoke", IndexerID: 3, SNodeNodeID: "snode-c",
		PayloadHash: header.GetPayloadHash(), PayloadLength: header.GetPayloadLength(), IssuedAt: time.Now().Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.PutPayloadInline(metadata.AppendToOutgoingContext(ctx, writeauth.MetadataKey, token), request)
	if err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("signed put = %v, %v", result, err)
	}
}

func TestWritePolicyArbiterSourceParsesAndValidates(t *testing.T) {
	environment := map[string]string{
		"DA_STORE_WRITE_ALLOWLIST_ARBITER":                "arbiter-0:7080, arbiter-1:7080",
		"DA_STORE_WRITE_NETWORK_ID":                       "devnet2",
		"DA_STORE_WRITE_ALLOWLIST_ARBITER_MAX_RECV_BYTES": "1048576",
		"DA_STORE_WRITE_QUARANTINE":                       "dry_run",
	}
	cfg, err := parseConfig([]string{"--write-auth=enforce", "--dev"}, func(name string) (string, bool) {
		value, ok := environment[name]
		return value, ok
	}, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WriteAllowlistArbiter != "arbiter-0:7080, arbiter-1:7080" || cfg.WriteNetworkID != "devnet2" || cfg.WriteAllowlistArbiterMaxRecv != 1<<20 || cfg.WriteQuarantine != "dry_run" {
		t.Fatalf("parsed = %+v", cfg)
	}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	if addrs, err := splitAddrs(cfg.WriteAllowlistArbiter); err != nil || len(addrs) != 2 || addrs[1] != "arbiter-1:7080" {
		t.Fatalf("addrs = %v, %v", addrs, err)
	}
}

func TestWritePolicyFileMustMatchTheNetworkID(t *testing.T) {
	allowlist := filepath.Join(t.TempDir(), "allowlist.json")
	if err := os.WriteFile(allowlist, []byte(`{"network_id":"smoke","writers":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := defaultConfig()
	cfg.WriteAuth, cfg.WriteAllowlistFile, cfg.WriteNetworkID = "dry_run", allowlist, "other"
	if _, err := buildWritePolicy(cfg, nil, prometheus.NewRegistry(), log.New(io.Discard, "", 0)); err == nil {
		t.Fatal("a file for another network was accepted")
	}
	cfg.WriteNetworkID = "smoke"
	if _, err := buildWritePolicy(cfg, nil, prometheus.NewRegistry(), log.New(io.Discard, "", 0)); err != nil {
		t.Fatal(err)
	}
}

// registryServer serves a fixed TableRegistry snapshot, or nothing until
// snapshot is set.
type registryServer struct {
	pb.UnimplementedTableRegistryServer
	snapshot atomic.Pointer[pb.TableRegistrySnapshot]
}

func (r *registryServer) GetTableRegistry(context.Context, *emptypb.Empty) (*pb.TableRegistrySnapshot, error) {
	if snapshot := r.snapshot.Load(); snapshot != nil {
		return snapshot, nil
	}
	return nil, status.Error(codes.FailedPrecondition, arbiterallowlist.DisabledMessage)
}

func (r *registryServer) WatchTableRegistry(_ *pb.WatchTableRegistryRequest, stream grpc.ServerStreamingServer[pb.TableRegistrySnapshot]) error {
	<-stream.Context().Done()
	return stream.Context().Err()
}

func TestDevModeWriteAuthFromTheArbiterSmoke(t *testing.T) {
	key := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{9}, 32))
	arbiterListener, err := net.Listen("tcp", "127.0.0.1:0")
	if errors.Is(err, syscall.EPERM) {
		t.Skipf("host sandbox forbids loopback listeners: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	registry := &registryServer{}
	arbiter := grpc.NewServer()
	pb.RegisterTableRegistryServer(arbiter, registry)
	go func() { _ = arbiter.Serve(arbiterListener) }()
	defer arbiter.Stop()

	cfg := defaultConfig()
	cfg.Dev = true
	cfg.DataListenAddr = "127.0.0.1:0"
	cfg.WriteAuth = "enforce"
	cfg.WriteAllowlistArbiter = arbiterListener.Addr().String()
	cfg.WriteNetworkID = "smoke"
	running, err := start(context.Background(), cfg, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = running.Shutdown(ctx)
	}()
	connection, err := grpc.NewClient(running.DataAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := pb.NewPayloadStoreClient(connection)
	payload := []byte("arbiter allowlist smoke")
	digest := sha256.Sum256(payload)
	header := &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(digest[:]), PayloadLength: uint64(len(payload))}
	put := func() error {
		token, err := writeauth.Sign(key, writeauth.Claims{
			Purpose: writeauth.Purpose, NetworkID: "smoke", IndexerID: 3, SNodeNodeID: "snode-c",
			PayloadHash: header.GetPayloadHash(), PayloadLength: header.GetPayloadLength(), IssuedAt: time.Now().Unix(),
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err = client.PutPayloadInline(metadata.AppendToOutgoingContext(ctx, writeauth.MetadataKey, token),
			&pb.PutPayloadInlineRequest{Header: header, Payload: payload})
		return err
	}
	// The registry is disabled: the store serves, but puts are retryable.
	if err := put(); status.Code(err) != codes.Unavailable {
		t.Fatalf("put before the allowlist loads: %v, want UNAVAILABLE", err)
	}
	registry.snapshot.Store(&pb.TableRegistrySnapshot{Version: 1, SiIndexers: []*pb.SIIndexerEntry{
		{IndexerId: 3, ActivationBlock: 1, Signer: writeauth.Address(key.PubKey()), SnodeNodeId: "snode-c"}}})
	// The follower retries a disabled registry every 10s.
	deadline := time.Now().Add(20 * time.Second)
	for {
		err := put()
		if err == nil {
			break
		}
		if status.Code(err) != codes.Unavailable || time.Now().After(deadline) {
			t.Fatalf("put after the registry lists the writer: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestDevModeWriteQuarantineFromTheArbiterSmoke(t *testing.T) {
	key := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{9}, 32))
	arbiterListener, err := net.Listen("tcp", "127.0.0.1:0")
	if errors.Is(err, syscall.EPERM) {
		t.Skipf("host sandbox forbids loopback listeners: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	registry := &registryServer{}
	registry.snapshot.Store(&pb.TableRegistrySnapshot{Version: 1, QuarantinedIndexers: []uint64{3}, SiIndexers: []*pb.SIIndexerEntry{
		{IndexerId: 3, ActivationBlock: 1, Signer: writeauth.Address(key.PubKey()), SnodeNodeId: "snode-c"}}})
	arbiter := grpc.NewServer()
	pb.RegisterTableRegistryServer(arbiter, registry)
	go func() { _ = arbiter.Serve(arbiterListener) }()
	defer arbiter.Stop()

	cfg := defaultConfig()
	cfg.Dev = true
	cfg.DataListenAddr = "127.0.0.1:0"
	cfg.WriteAuth = "enforce"
	cfg.WriteQuarantine = "enforce"
	cfg.WriteAllowlistArbiter = arbiterListener.Addr().String()
	cfg.WriteNetworkID = "smoke"
	running, err := start(context.Background(), cfg, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = running.Shutdown(ctx)
	}()
	connection, err := grpc.NewClient(running.DataAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := pb.NewPayloadStoreClient(connection)
	payload := []byte("quarantine smoke")
	digest := sha256.Sum256(payload)
	header := &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(digest[:]), PayloadLength: uint64(len(payload))}
	deadline := time.Now().Add(10 * time.Second)
	for {
		token, err := writeauth.Sign(key, writeauth.Claims{
			Purpose: writeauth.Purpose, NetworkID: "smoke", IndexerID: 3, SNodeNodeID: "snode-c",
			PayloadHash: header.GetPayloadHash(), PayloadLength: header.GetPayloadLength(), IssuedAt: time.Now().Unix(),
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err = client.PutPayloadInline(metadata.AppendToOutgoingContext(ctx, writeauth.MetadataKey, token),
			&pb.PutPayloadInlineRequest{Header: header, Payload: payload})
		cancel()
		if status.Code(err) == codes.PermissionDenied {
			return
		}
		// UNAVAILABLE until the first snapshot is installed.
		if status.Code(err) != codes.Unavailable || time.Now().After(deadline) {
			t.Fatalf("put by a quarantined indexer: %v, want PERMISSION_DENIED", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
