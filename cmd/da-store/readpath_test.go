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
	"strings"
	"syscall"
	"testing"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestCacheAndPeerConfigFromEnvironmentAndFlags(t *testing.T) {
	environment := map[string]string{
		"DA_STORE_CACHE_MAX_BYTES":        "1048576",
		"DA_STORE_CACHE_MAX_OBJECT_BYTES": "4096",
		"DA_STORE_PEER_LISTEN_ADDR":       ":9003",
		"DA_STORE_PEER_SELF_ADDR":         "10.0.0.1:9003",
		"DA_STORE_PEER_DNS":               "env-peers",
		"DA_STORE_METRICS_LISTEN_ADDR":    ":9090",
	}
	lookup := func(name string) (string, bool) {
		value, ok := environment[name]
		return value, ok
	}
	cfg, err := parseConfig([]string{"--peer-dns=flag-peers", "--cache-max-object-bytes=8192"}, lookup, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.CacheMaxBytes != 1<<20 || cfg.CacheMaxObjectBytes != 8192 || cfg.PeerListenAddr != ":9003" ||
		cfg.PeerSelfAddr != "10.0.0.1:9003" || cfg.PeerDNS != "flag-peers" || cfg.MetricsListenAddr != ":9090" {
		t.Fatalf("parsed config = %+v", cfg)
	}
	if err := cfg.validateCache(); err != nil {
		t.Fatalf("validateCache = %v", err)
	}
	if defaults := defaultConfig(); defaults.CacheMaxBytes != 0 || defaults.CacheMaxObjectBytes != 8<<20 ||
		defaults.PeerListenAddr != "" || defaults.MetricsListenAddr != "" {
		t.Fatalf("cache defaults = %+v, want everything off and 8 MiB objects", defaults)
	}
}

func TestCacheAndPeerValidation(t *testing.T) {
	valid := defaultConfig()
	valid.CacheMaxBytes = 1 << 20
	valid.CacheMaxObjectBytes = 64 << 10
	valid.PeerListenAddr = ":9003"
	valid.PeerSelfAddr = "10.0.0.1:9003"
	valid.PeerAddrs = "10.0.0.1:9003, 10.0.0.2:9003"
	if err := valid.validateCache(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if got := valid.peerAddrs(); len(got) != 2 || got[1] != "10.0.0.2:9003" {
		t.Fatalf("peerAddrs = %q", got)
	}
	for name, mutate := range map[string]func(*config){
		"object above budget": func(c *config) { c.CacheMaxObjectBytes = c.CacheMaxBytes + 1 },
		"zero object limit":   func(c *config) { c.CacheMaxObjectBytes = 0 },
		"peers without cache": func(c *config) { c.CacheMaxBytes = 0 },
		"peers without self":  func(c *config) { c.PeerSelfAddr = "" },
		"both memberships":    func(c *config) { c.PeerDNS = "peers" },
		"no membership":       func(c *config) { c.PeerAddrs = "" },
		"peer flags unused":   func(c *config) { c.PeerListenAddr = "" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := valid
			mutate(&cfg)
			if err := cfg.validateCache(); err == nil {
				t.Fatal("validateCache accepted the config")
			}
		})
	}
}

func TestDevModeWithCachePeersAndMetrics(t *testing.T) {
	cfg := defaultConfig()
	cfg.Dev = true
	cfg.DataListenAddr = "127.0.0.1:0"
	cfg.CacheMaxBytes = 1 << 20
	cfg.CacheMaxObjectBytes = 64 << 10
	cfg.PeerListenAddr = "127.0.0.1:0"
	cfg.PeerSelfAddr = "127.0.0.1:1" // the only member: this replica owns everything
	cfg.PeerAddrs = "127.0.0.1:1"
	cfg.MetricsListenAddr = "127.0.0.1:0"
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
		if err := running.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}()

	connection, err := grpc.NewClient(running.DataAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := pb.NewPayloadStoreClient(connection)
	payload := []byte("cached dev-mode payload")
	digest := sha256.Sum256(payload)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	put, err := client.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{
		Header:  &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(digest[:]), PayloadLength: uint64(len(payload))},
		Payload: payload,
	})
	if err != nil || put.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("put = %+v, %v", put, err)
	}
	stream, err := client.FetchPayloads(ctx, &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{{PayloadRef: put.GetPayloadRef()}}})
	if err != nil {
		t.Fatal(err)
	}
	var fetched bytes.Buffer
	for {
		frame, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		fetched.Write(frame.GetData().GetChunk())
	}
	if !bytes.Equal(fetched.Bytes(), payload) {
		t.Fatalf("fetched %q", fetched.Bytes())
	}

	// The peer plane serves the owner side of the protocol.
	response, err := http.Get("http://" + running.HTTPAddr("peer") + "/v1/blobs/" + hex.EncodeToString(digest[:]) + "-" + "23")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK || !bytes.Equal(body, payload) {
		t.Fatalf("peer GET = %d %q", response.StatusCode, body)
	}

	response, err = http.Get("http://" + running.HTTPAddr("metrics") + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(response.Body)
	response.Body.Close()
	for _, want := range []string{
		`da_store_cache_writethrough_total{dest="local"} 1`,
		`da_store_cache_lookups_total{result="hit"} 1`,
		`da_store_blob_op_duration_seconds_count{op="commit",outcome="ok"} 1`,
		`da_store_peer_served_total{op="get",outcome="ok"} 1`,
		`da_store_peer_members 1`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metrics lack %q", want)
		}
	}
}
