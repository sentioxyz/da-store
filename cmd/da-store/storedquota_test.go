package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

func TestStoredBytesQuotaDefaultsOffAndParses(t *testing.T) {
	cfg := defaultConfig()
	if cfg.WriteStoredBytesQuota != "off" || cfg.WriteStoredBytesLimit < cfg.Limits.MaxPayloadBytes || cfg.WriteStoredBytesFlush < time.Second {
		t.Fatalf("stored-bytes defaults = %q %d %s", cfg.WriteStoredBytesQuota, cfg.WriteStoredBytesLimit, cfg.WriteStoredBytesFlush)
	}
	environment := map[string]string{
		"DA_STORE_WRITE_STORED_BYTES_QUOTA": "dry_run",
		"DA_STORE_WRITE_STORED_BYTES_LIMIT": "1099511627776",
		"DA_STORE_WRITE_STORED_BYTES_FLUSH": "30s",
	}
	cfg, err := parseConfig([]string{"--write-stored-bytes-limit=536870912"}, func(name string) (string, bool) {
		value, ok := environment[name]
		return value, ok
	}, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WriteStoredBytesQuota != "dry_run" || cfg.WriteStoredBytesLimit != 512<<20 || cfg.WriteStoredBytesFlush != 30*time.Second {
		t.Fatalf("parsed = %q %d %s", cfg.WriteStoredBytesQuota, cfg.WriteStoredBytesLimit, cfg.WriteStoredBytesFlush)
	}
}

func TestStoredBytesQuotaValidation(t *testing.T) {
	withAuth := func(c *config, auth, stored string) {
		c.WriteAuth, c.WriteAllowlistFile, c.WriteStoredBytesQuota = auth, "/x", stored
	}
	for name, mutate := range map[string]func(*config){
		"bad mode":                func(c *config) { withAuth(c, "dry_run", "on") },
		"without auth":            func(c *config) { c.WriteStoredBytesQuota = "dry_run" },
		"enforce over dry_run":    func(c *config) { withAuth(c, "dry_run", "enforce") },
		"limit below max payload": func(c *config) { withAuth(c, "dry_run", "dry_run"); c.WriteStoredBytesLimit = 1 },
		"flush faster than 1/s":   func(c *config) { withAuth(c, "dry_run", "dry_run"); c.WriteStoredBytesFlush = 500 * time.Millisecond },
		"zero flush":              func(c *config) { withAuth(c, "enforce", "enforce"); c.WriteStoredBytesFlush = 0 },
	} {
		cfg := defaultConfig()
		cfg.Dev = true
		mutate(&cfg)
		if err := cfg.validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	cfg := defaultConfig()
	cfg.Dev = true
	withAuth(&cfg, "enforce", "enforce")
	if err := cfg.validate(); err != nil {
		t.Fatalf("valid stored-bytes config refused: %v", err)
	}
}

func TestDevModeStoredBytesQuotaSmoke(t *testing.T) {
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
	cfg.WriteStoredBytesQuota = "enforce"
	cfg.WriteStoredBytesFlush = time.Second
	running, err := start(context.Background(), cfg, log.New(io.Discard, "", 0))
	if errors.Is(err, syscall.EPERM) {
		t.Skipf("host sandbox forbids loopback listeners: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	shutdown := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return running.Shutdown(ctx)
	}
	defer func() { _ = shutdown() }()
	connection, err := grpc.NewClient(running.DataAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := pb.NewPayloadStoreClient(connection)
	payload := []byte("stored bytes smoke")
	digest := sha256.Sum256(payload)
	header := &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(digest[:]), PayloadLength: uint64(len(payload))}
	token, err := writeauth.Sign(key, writeauth.Claims{
		Purpose: writeauth.Purpose, NetworkID: "smoke", IndexerID: 3, SNodeNodeID: "snode-c",
		PayloadHash: header.GetPayloadHash(), PayloadLength: header.GetPayloadLength(), IssuedAt: time.Now().Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := client.PutPayloadInline(metadata.AppendToOutgoingContext(ctx, writeauth.MetadataKey, token),
		&pb.PutPayloadInlineRequest{Header: header, Payload: payload})
	if err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("signed put = %v, %v", result, err)
	}
	response, err := http.Get("http://" + running.HTTPAddr("metrics") + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if want := `da_store_stored_bytes{indexer="3"} 18`; !strings.Contains(string(body), want) {
		t.Fatalf("metrics lack %q:\n%s", want, body)
	}
	if err := shutdown(); err != nil {
		t.Fatalf("shutdown with the ledger's last flush: %v", err)
	}
}
