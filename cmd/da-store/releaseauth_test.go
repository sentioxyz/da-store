package main

import (
	"bytes"
	"context"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/releaseauth"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const testAuthority = "0x00000000000000000000000000000000000000aa"

func TestReleaseAuthParsesAndValidates(t *testing.T) {
	if cfg := defaultConfig(); cfg.Enforcement != "off" || cfg.ReleaseAuthorityAddresses != "" || cfg.ReleaseAuthMaxSkew != releaseauth.DefaultMaxSkew {
		t.Fatalf("defaults = %q %q %s", cfg.Enforcement, cfg.ReleaseAuthorityAddresses, cfg.ReleaseAuthMaxSkew)
	}
	environment := map[string]string{
		"DA_STORE_ENFORCEMENT":                 "dry_run",
		"DA_STORE_RELEASE_AUTHORITY_ADDRESSES": testAuthority,
		"DA_STORE_RELEASE_AUTH_MAX_SKEW":       "2m",
	}
	cfg, err := parseConfig([]string{"--dev"}, func(name string) (string, bool) {
		value, ok := environment[name]
		return value, ok
	}, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Enforcement != "dry_run" || cfg.ReleaseAuthorityAddresses != testAuthority || cfg.ReleaseAuthMaxSkew != 2*time.Minute {
		t.Fatalf("parsed = %+v", cfg)
	}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"on", "enforce"} {
		on := cfg
		on.Enforcement = mode
		if err := on.validate(); err != nil {
			t.Fatalf("--enforcement=%s with authorities: %v", mode, err)
		}
	}

	for name, tc := range map[string]struct {
		mutate func(*config)
		want   string
	}{
		"on without list":      {func(c *config) { c.Enforcement = "on" }, "--release-authority-addresses"},
		"enforce without list": {func(c *config) { c.Enforcement = "enforce" }, "--release-authority-addresses"},
		"bad mode":             {func(c *config) { c.Enforcement = "yes" }, "off, dry_run or on"},
		"dry_run without list": {func(c *config) { c.Enforcement = "dry_run" }, "--release-authority-addresses"},
		"list without dry_run": {func(c *config) { c.ReleaseAuthorityAddresses = testAuthority }, "--enforcement=dry_run or on"},
		"bad address":          {func(c *config) { c.Enforcement, c.ReleaseAuthorityAddresses = "dry_run", "0x12" }, "address"},
		"non-positive max skew": {func(c *config) {
			c.Enforcement, c.ReleaseAuthorityAddresses, c.ReleaseAuthMaxSkew = "dry_run", testAuthority, 0
		}, "max-skew"},
	} {
		cfg := defaultConfig()
		cfg.Dev = true
		tc.mutate(&cfg)
		if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error naming %q", name, err, tc.want)
		}
	}
}

func TestDevModeReleaseAuthDryRunSmoke(t *testing.T) {
	authority := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{7}, 32))
	var logs bytes.Buffer
	cfg := defaultConfig()
	cfg.Dev = true
	cfg.DataListenAddr = "127.0.0.1:0"
	cfg.Enforcement = "dry_run"
	cfg.ReleaseAuthorityAddresses = writeauth.Address(authority.PubKey())
	running, err := start(context.Background(), cfg, log.New(&logs, "", 0))
	if err != nil {
		if strings.Contains(err.Error(), "operation not permitted") {
			t.Skipf("host sandbox forbids loopback listeners: %v", err)
		}
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = running.Shutdown(ctx)
	}()
	connection, err := grpc.NewClient(running.ControlAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	lifecycle := pb.NewPayloadLifecycleClient(connection)
	key := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_AUDIT, ScopeKey: "9"}
	seq := uint64(1<<32 | 1)
	token, err := releaseauth.Sign(authority, releaseauth.Claims{Purpose: releaseauth.Purpose, IssuedAt: time.Now().Unix(), ReleaseSeq: &seq,
		CmdHash: releaseauth.KeyHash(releaseauth.KeyBody{HolderID: "arbiter", Purpose: int32(pb.PinPurpose_PIN_PURPOSE_AUDIT), ScopeKey: "9"})})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, jws := range []string{token, ""} {
		result, err := lifecycle.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: key, AuthorityJws: jws})
		if err != nil || result.GetCode() != pb.ReleaseCode_RELEASE_CODE_OK {
			t.Fatalf("dry_run release = %v, %v; want OK", result, err)
		}
	}
	for _, want := range []string{"release auth dry_run", "release_auth=ok", "release_auth=missing"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs do not contain %q:\n%s", want, logs.String())
		}
	}
}

func TestDevModeReleaseAuthEnforceSmoke(t *testing.T) {
	authority := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{8}, 32))
	var logs bytes.Buffer
	cfg := defaultConfig()
	cfg.Dev = true
	cfg.DataListenAddr = "127.0.0.1:0"
	cfg.Enforcement = "on"
	cfg.ReleaseAuthorityAddresses = writeauth.Address(authority.PubKey())
	running, err := start(context.Background(), cfg, log.New(&logs, "", 0))
	if err != nil {
		if strings.Contains(err.Error(), "operation not permitted") {
			t.Skipf("host sandbox forbids loopback listeners: %v", err)
		}
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = running.Shutdown(ctx)
	}()
	connection, err := grpc.NewClient(running.ControlAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	lifecycle := pb.NewPayloadLifecycleClient(connection)
	key := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "5"}
	sign := func(seq uint64) string {
		token, err := releaseauth.Sign(authority, releaseauth.Claims{Purpose: releaseauth.Purpose, IssuedAt: time.Now().Unix(), ReleaseSeq: &seq,
			CmdHash: releaseauth.KeyHash(releaseauth.KeyBody{HolderID: "arbiter", Purpose: int32(pb.PinPurpose_PIN_PURPOSE_REPLAY), ScopeKey: "5"})})
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first := sign(2<<32 | 1)
	for _, tc := range []struct {
		jws  string
		want pb.ReleaseCode
	}{
		{first, pb.ReleaseCode_RELEASE_CODE_OK},
		{first, pb.ReleaseCode_RELEASE_CODE_OK}, // identical retry
		{sign(1<<32 | 9), pb.ReleaseCode_RELEASE_CODE_UNAUTHORIZED},
		{"", pb.ReleaseCode_RELEASE_CODE_UNAUTHORIZED},
		{sign(2<<32 | 2), pb.ReleaseCode_RELEASE_CODE_OK},
	} {
		result, err := lifecycle.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: key, AuthorityJws: tc.jws})
		if err != nil || result.GetCode() != tc.want {
			t.Fatalf("enforced release = %v, %v; want %s", result, err, tc.want)
		}
	}
	for _, want := range []string{"release auth on", "release_auth=ok", "release_auth=identical_retry", "release_auth=seq_stale", "release_auth=missing", "watermark_write=tombstone"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs do not contain %q:\n%s", want, logs.String())
		}
	}
}
