package main

import (
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestArbiterTLSFlags(t *testing.T) {
	env := map[string]string{"DA_STORE_ARBITER_TLS_CA_FILE": "/ca.crt", "DA_STORE_ARBITER_TLS_SERVER_NAME": "voter.example"}
	cfg, err := parseConfig([]string{"--dev", "--arbiter-tls-cert-file=/c", "--arbiter-tls-key-file=/k"}, func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	}, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ArbiterTLSCAFile != "/ca.crt" || cfg.ArbiterTLSCertFile != "/c" || cfg.ArbiterTLSKeyFile != "/k" || cfg.ArbiterTLSServerName != "voter.example" {
		t.Fatalf("parsed %+v", cfg)
	}

	for name, c := range map[string]struct {
		mutate  func(*config)
		wantErr string
	}{
		"off":         {func(c *config) {}, ""},
		"no follower": {func(c *config) { c.ArbiterTLSCAFile = "/ca" }, "need --write-allowlist-arbiter"},
		"cert without ca": {func(c *config) {
			c.ArbiterTLSCertFile, c.ArbiterTLSKeyFile, c.WriteAllowlistArbiter = "/c", "/k", "a:1"
		}, "CA file is required"},
		"cert without key": {func(c *config) {
			c.ArbiterTLSCAFile, c.ArbiterTLSCertFile, c.WriteAllowlistArbiter = "/ca", "/c", "a:1"
		}, "set together"},
		"allowlist follower": {func(c *config) { c.ArbiterTLSCAFile, c.WriteAllowlistArbiter = "/ca", "a:1" }, ""},
		"authority follower": {func(c *config) { c.ArbiterTLSCAFile, c.ReleaseAuthoritySource = "/ca", releaseAuthoritySourceFollow }, ""},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := defaultConfig()
			c.mutate(&cfg)
			err := cfg.validateArbiterTLS()
			if c.wantErr == "" && err != nil || c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
				t.Fatalf("err = %v, want %q", err, c.wantErr)
			}
		})
	}

	logger := log.New(io.Discard, "", 0)
	cfg = defaultConfig()
	if creds, err := cfg.arbiterCredentials("devnet2", logger); creds != nil || err != nil {
		t.Fatalf("no TLS: %v %v", creds, err)
	}
	cfg.ArbiterTLSCAFile = filepath.Join(t.TempDir(), "missing.crt")
	if _, err := cfg.arbiterCredentials("devnet2", logger); err == nil {
		t.Fatal("missing CA bundle accepted")
	}
}
