package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/sibackupbroker"
)

func testEnv(extra map[string]string) func(string) (string, bool) {
	env := map[string]string{
		envParentKeyID:  "parentkeyid0000",
		envParentSecret: "parentsecret0000",
	}
	for k, v := range extra {
		env[k] = v
	}
	return func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	}
}

func validArgs(overrides ...string) []string {
	args := []string{
		"--network-id=sentio-devnet2",
		"--account-id=0123456789abcdef0123456789abcdef",
		"--bucket=si-backup-example",
		"--rpc-url=http://127.0.0.1:1",
		"--registry-address=0x00000000000000000000000000000000000000AA",
		"--allowlist=0, 1,2,2",
		"--write-ttl=90m",
		"--quota-bytes=1099511627776",
	}
	return append(args, overrides...)
}

func TestParseConfig(t *testing.T) {
	cfg, err := parseConfig(validArgs(), testEnv(nil), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(cfg.owners) != "[0 1 2]" || cfg.ReadTTL != 12*time.Hour || cfg.WriteTTL != 90*time.Minute ||
		cfg.WritePerDay != 24 || cfg.ReadPerDay != 96 || cfg.ParentAccessKeyID != "parentkeyid0000" {
		t.Fatalf("config %+v", cfg)
	}
	// Every setting also comes from the environment.
	cfg, err = parseConfig(nil, testEnv(map[string]string{
		"SI_BACKUP_BROKER_NETWORK_ID":       "n",
		"SI_BACKUP_BROKER_ACCOUNT_ID":       "0123456789abcdef0123456789abcdef",
		"SI_BACKUP_BROKER_BUCKET":           "bucket-1",
		"SI_BACKUP_BROKER_RPC_URL":          "http://rpc",
		"SI_BACKUP_BROKER_REGISTRY_ADDRESS": "0x00000000000000000000000000000000000000aa",
		"SI_BACKUP_BROKER_ALLOWLIST":        "5",
		"SI_BACKUP_BROKER_WRITE_TTL":        "2h",
		"SI_BACKUP_BROKER_READ_TTL":         "6h",
		"SI_BACKUP_BROKER_QUOTA_BYTES":      "1000",
		"SI_BACKUP_BROKER_WRITE_PER_DAY":    "3",
	}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NetworkID != "n" || cfg.ReadTTL != 6*time.Hour || cfg.WritePerDay != 3 || fmt.Sprint(cfg.owners) != "[5]" {
		t.Fatalf("config from env %+v", cfg)
	}
}

func TestParseConfigRefuses(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		env  map[string]string
		want string
	}{
		"credential flag":        {args: validArgs("--r2-secret-access-key=x"), want: "read only from"},
		"credential flag spaced": {args: validArgs("-r2-access-key-id", "x"), want: "read only from"},
		"session token flag":     {args: validArgs("--session-token=x"), want: "read only from"},
		"no parent key id":       {args: validArgs(), env: map[string]string{envParentKeyID: ""}, want: envParentKeyID},
		"no parent secret":       {args: validArgs(), env: map[string]string{envParentSecret: ""}, want: envParentSecret},
		"write ttl above 12h":    {args: validArgs("--write-ttl=12h1s"), want: "cap"},
		"read ttl above 12h":     {args: validArgs("--read-ttl=13h"), want: "cap"},
		"write ttl missing":      {args: validArgs("--write-ttl=0"), want: "--write-ttl"},
		"empty allowlist":        {args: validArgs("--allowlist= , "), want: "--allowlist"},
		"bad allowlist":          {args: validArgs("--allowlist=0,x"), want: "--allowlist"},
		"no quota":               {args: validArgs("--quota-bytes=0"), want: "--quota-bytes"},
		"bad account":            {args: validArgs("--account-id=ACCOUNT"), want: "--account-id"},
		"bad registry":           {args: validArgs("--registry-address=0x12"), want: "--registry-address"},
		"no network":             {args: validArgs("--network-id="), want: "--network-id"},
		"zero rate":              {args: validArgs("--read-per-day=0"), want: "per-day"},
		"positional":             {args: validArgs("extra"), want: "positional"},
	} {
		_, err := parseConfig(tc.args, testEnv(tc.env), io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
		if err != nil && strings.Contains(err.Error(), "parentsecret0000") {
			t.Errorf("%s: error leaks the parent secret", name)
		}
	}
}

// TestBrokerEndToEnd wires the command's broker to a fake L2 JSON-RPC that
// answers every registry call true, and mints a write credential.
func TestBrokerEndToEnd(t *testing.T) {
	rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID uint64 `json:"id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":"0x0000000000000000000000000000000000000000000000000000000000000001"}`, req.ID)
	}))
	defer rpc.Close()
	cfg, err := parseConfig(validArgs("--rpc-url="+rpc.URL), testEnv(nil), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	broker, _, err := newBroker(cfg, log.New(&logs, "", 0), prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	key := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{7}, 32))
	token, err := sibackupbroker.Sign(key, sibackupbroker.Claims{
		Purpose: sibackupbroker.Purpose, NetworkID: "sentio-devnet2", IndexerID: 1, Access: sibackupbroker.AccessWrite,
		IssuedAt: time.Now().Unix(), Nonce: strings.Repeat("ab", 16),
	})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{"request": token})
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	broker.Handler().ServeHTTP(rec, req)
	var out map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if out["bucket_url"] != "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com/si-backup-example" {
		t.Fatalf("response %v", out)
	}
	if !broker.Ready() {
		t.Fatal("not ready after a registry answer")
	}
	if strings.Contains(logs.String(), out["session_token"]) || strings.Contains(logs.String(), token) {
		t.Fatal("log leaks the token or the request")
	}
}
