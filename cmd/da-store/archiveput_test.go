package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestDevModeArchivePutSmoke: an Arbiter archive put token verifies against
// the ReleasePins authority list under --write-auth=enforce, and is refused
// with a clear reason when release enforcement is off.
func TestDevModeArchivePutSmoke(t *testing.T) {
	indexer := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{9}, 32))
	authority := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{10}, 32))
	allowlist := filepath.Join(t.TempDir(), "allowlist.json")
	if err := os.WriteFile(allowlist, []byte(`{"network_id":"smoke","writers":[{"indexer_id":3,"signer":"`+
		writeauth.Address(indexer.PubKey())+`","snode_node_id":"snode-c"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, enforcement := range []string{"on", "off"} {
		var logs bytes.Buffer
		cfg := defaultConfig()
		cfg.Dev = true
		cfg.DataListenAddr = "127.0.0.1:0"
		cfg.WriteAuth = "enforce"
		cfg.WriteAllowlistFile = allowlist
		cfg.WriteQuota = "enforce"
		cfg.WriteQuotaPutsBurst = 1
		cfg.Enforcement = enforcement
		if enforcement != "off" {
			cfg.ReleaseAuthorityAddresses = writeauth.Address(authority.PubKey())
		}
		running, err := start(context.Background(), cfg, log.New(&logs, "", 0))
		if errors.Is(err, syscall.EPERM) {
			t.Skipf("host sandbox forbids loopback listeners: %v", err)
		}
		if err != nil {
			t.Fatal(err)
		}
		connection, err := grpc.NewClient(running.DataAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		client := pb.NewPayloadStoreClient(connection)
		payload := []byte("history archive smoke " + enforcement)
		digest := sha256.Sum256(payload)
		header := &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(digest[:]), PayloadLength: uint64(len(payload))}
		token, err := writeauth.SignArchive(authority, writeauth.ArchiveClaims{
			Purpose: writeauth.ArchivePurpose, NetworkID: "smoke", HolderID: writeauth.ArchiveHolderID,
			PinPurpose: writeauth.ArchivePinPurpose, ScopeKey: writeauth.ArchiveScopeKey("smoke", 1024),
			PayloadHash: header.GetPayloadHash(), PayloadLength: header.GetPayloadLength(), IssuedAt: time.Now().Unix(),
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), writeauth.MetadataKey, token), 5*time.Second)
		request := &pb.PutPayloadInlineRequest{Header: header, Payload: payload}
		// Twice: the one-put write quota burst must not apply to the archive.
		for range 2 {
			result, err := client.PutPayloadInline(ctx, request)
			if enforcement == "off" {
				if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), "release authority list") {
					t.Fatalf("archive put without a release authority list: %v, want PERMISSION_DENIED", err)
				}
			} else if err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
				t.Fatalf("archive put = %v, %v", result, err)
			}
		}
		cancel()
		_ = connection.Close()
		shutdownCtx, stop := context.WithTimeout(context.Background(), 2*time.Second)
		_ = running.Shutdown(shutdownCtx)
		stop()
		want := "archive puts (da-archive-put-v1) are verified against the release authority list"
		if enforcement == "off" {
			want = "archive puts (da-archive-put-v1) are refused"
		}
		if !strings.Contains(logs.String(), want) {
			t.Errorf("--enforcement=%s: logs do not contain %q:\n%s", enforcement, want, logs.String())
		}
	}
}
