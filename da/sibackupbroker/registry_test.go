package sibackupbroker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/sentioxyz/da-store/da/s3client"
)

const testRegistryAddress = "0x00000000000000000000000000000000000000aa"

// fakeRPC is a JSON-RPC endpoint that records eth_call data and answers
// with result (or an RPC error when rpcErr is set).
type fakeRPC struct {
	mu     sync.Mutex
	calls  []map[string]any
	result string
	rpcErr bool
}

func (f *fakeRPC) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		JSONRPC string `json:"jsonrpc"`
		ID      uint64 `json:"id"`
		Method  string `json:"method"`
		Params  []any  `json:"params"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.JSONRPC != "2.0" {
		http.Error(w, "bad request", 400)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rpcErr {
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"error":{"code":-32000,"message":"execution reverted"}}`, req.ID)
		return
	}
	switch req.Method {
	case "eth_blockNumber":
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":"0x10"}`, req.ID)
	case "eth_call":
		call := req.Params[0].(map[string]any)
		call["block"] = req.Params[1]
		f.calls = append(f.calls, call)
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":%q}`, req.ID, f.result)
	default:
		http.Error(w, "method", 400)
	}
}

const (
	abiTrue  = "0x0000000000000000000000000000000000000000000000000000000000000001"
	abiFalse = "0x0000000000000000000000000000000000000000000000000000000000000000"
)

func TestRPCRegistryEncoding(t *testing.T) {
	rpc := &fakeRPC{result: abiTrue}
	server := httptest.NewServer(rpc)
	defer server.Close()
	registry, err := NewRPCRegistry(server.URL, strings.ToUpper(testRegistryAddress[2:4])+testRegistryAddress[4:], nil)
	if err == nil {
		t.Fatal("address without 0x accepted")
	}
	registry, err = NewRPCRegistry(server.URL, "0x00000000000000000000000000000000000000AA", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if ok, err := registry.IsActiveIndexer(ctx, 258); err != nil || !ok {
		t.Fatalf("isActiveIndexer = %v, %v", ok, err)
	}
	signer := "0x1234567890abcdef1234567890abcdef12345678"
	if ok, err := registry.IsIndexerSigner(ctx, 2, signer); err != nil || !ok {
		t.Fatalf("isIndexerSigner = %v, %v", ok, err)
	}
	// Selectors from `cast sig`: isActiveIndexer(uint256) 0x52d723a6,
	// isIndexerSigner(uint256,address) 0xd52da9be.
	want := []string{
		"0x52d723a6" + "0000000000000000000000000000000000000000000000000000000000000102",
		"0xd52da9be" + "0000000000000000000000000000000000000000000000000000000000000002" +
			"0000000000000000000000001234567890abcdef1234567890abcdef12345678",
	}
	if len(rpc.calls) != 2 {
		t.Fatalf("calls %v", rpc.calls)
	}
	for i, call := range rpc.calls {
		if call["data"] != want[i] || call["to"] != testRegistryAddress || call["block"] != "latest" {
			t.Errorf("call %d = %v, want data %s", i, call, want[i])
		}
	}
	rpc.result = abiFalse
	if ok, err := registry.IsActiveIndexer(ctx, 1); err != nil || ok {
		t.Fatalf("false answer = %v, %v", ok, err)
	}
	if err := registry.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.IsIndexerSigner(ctx, 1, "not-an-address"); err == nil {
		t.Fatal("bad signer accepted")
	}
}

func TestRPCRegistryErrors(t *testing.T) {
	ctx := context.Background()
	for name, result := range map[string]string{
		"no code":    "0x",
		"two words":  abiTrue + abiFalse[2:],
		"not a bool": "0x0000000000000000000000000000000000000000000000000000000000000002",
		"high bits":  "0x0100000000000000000000000000000000000000000000000000000000000001",
		"not hex":    "0xzz",
		"missing 0x": abiTrue[2:],
	} {
		rpc := &fakeRPC{result: result}
		server := httptest.NewServer(rpc)
		registry, _ := NewRPCRegistry(server.URL, testRegistryAddress, nil)
		if ok, err := registry.IsActiveIndexer(ctx, 1); err == nil {
			t.Errorf("%s: answered %v without error", name, ok)
		}
		server.Close()
	}
	rpc := &fakeRPC{rpcErr: true}
	server := httptest.NewServer(rpc)
	defer server.Close()
	registry, _ := NewRPCRegistry(server.URL, testRegistryAddress, nil)
	if _, err := registry.IsActiveIndexer(ctx, 1); err == nil || !strings.Contains(err.Error(), "execution reverted") {
		t.Fatalf("RPC error = %v", err)
	}
	if err := registry.Ping(ctx); err == nil {
		t.Fatal("ping through an RPC error")
	}
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", http.StatusBadGateway)
	}))
	defer down.Close()
	registry, _ = NewRPCRegistry(down.URL, testRegistryAddress, nil)
	if _, err := registry.IsActiveIndexer(ctx, 1); err == nil {
		t.Fatal("HTTP 502 answered")
	}
}

// TestS3PrefixSizer lists a two-page ListObjectsV2 answer through the shared
// S3 client (SigV4, path style) and checks the request it signs.
func TestS3PrefixSizer(t *testing.T) {
	var mu sync.Mutex
	var seen []*http.Request
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Clone(context.Background()))
		mu.Unlock()
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/xml")
		if r.URL.Query().Get("continuation-token") == "" {
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name><Prefix>owner-2/</Prefix><KeyCount>2</KeyCount><IsTruncated>true</IsTruncated><NextContinuationToken>page2</NextContinuationToken><Contents><Key>owner-2/a</Key><Size>100</Size></Contents><Contents><Key>owner-2/b</Key><Size>23</Size></Contents></ListBucketResult>`)
			return
		}
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name><Prefix>owner-2/</Prefix><KeyCount>1</KeyCount><IsTruncated>false</IsTruncated><Contents><Key>owner-2/c</Key><Size>1000</Size></Contents></ListBucketResult>`)
	}))
	defer server.Close()
	client, err := s3client.New(s3client.Config{Endpoint: server.URL, AccessKeyID: "parentkeyid0000", SecretAccessKey: "parentsecret0000", AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	size, err := S3PrefixSizer{Client: client, Bucket: testBucket}.PrefixBytes(context.Background(), "owner-2/")
	if err != nil || size != 1123 {
		t.Fatalf("size = %d, %v", size, err)
	}
	if len(seen) != 2 {
		t.Fatalf("%d requests", len(seen))
	}
	first := seen[0]
	if first.URL.Path != "/"+testBucket || first.URL.Query().Get("list-type") != "2" || first.URL.Query().Get("prefix") != "owner-2/" {
		t.Fatalf("request %s", first.URL)
	}
	if auth := first.Header.Get("Authorization"); !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=parentkeyid0000/") || !strings.Contains(auth, "/auto/s3/aws4_request") {
		t.Fatalf("authorization %q", auth)
	}
	if first.Header.Get("X-Amz-Security-Token") != "" {
		t.Fatal("parent credential sent a session token")
	}
}
