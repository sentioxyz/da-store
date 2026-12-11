package sibackupbroker

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

const (
	testAccount = "0123456789abcdef0123456789abcdef"
	testBucket  = "si-backup-example"
)

// testSigner uses a dummy parent, account and bucket; none of them exist.
var testSigner = LocalSigner{
	AccountID: testAccount, Bucket: testBucket,
	ParentAccessKeyID: "parentkeyid0000", ParentSecret: "parentsecret0000",
}

// TestMintMatchesReference pins LocalSigner to an independent Python
// implementation of the same local-signing algorithm (the one the deployment
// was validated against R2 with), run at time 1731234567 with the same
// parent, account and bucket:
//
//	mint(p, bucket, scope="object-read-write", prefixes=["owner-2/"], ttl=5400)
//	mint(p, bucket, scope="object-read-only", ttl=43200)
func TestMintMatchesReference(t *testing.T) {
	now := time.Unix(1731234567, 400_000_000)
	for _, tc := range []struct {
		name   string
		grant  Grant
		secret string
		token  string
	}{
		{
			name:   "write",
			grant:  Grant{Access: AccessWrite, IndexerID: 2, TTL: 5400 * time.Second},
			secret: "8d1836423b83f9afcee3a27ce130cc8f01ae1fcabe1a6423ba2d6d0125176b2b",
			token:  "and0L2V5SmhiR2NpT2lKSVV6STFOaUlzSW5SNWNDSTZJa3BYVkNKOS5leUppZFdOclpYUWlPaUp6YVMxaVlXTnJkWEF0WlhoaGJYQnNaU0lzSW5OMVlpSTZJakF4TWpNME5UWTNPRGxoWW1Oa1pXWXdNVEl6TkRVMk56ZzVZV0pqWkdWbUlpd2lhWE56SWpvaWNHRnlaVzUwYTJWNWFXUXdNREF3SWl3aVlYVmtJam9pTURFeU16UTFOamM0T1dGaVkyUmxaakF4TWpNME5UWTNPRGxoWW1Oa1pXWXVjakl1WTJ4dmRXUm1iR0Z5WlhOMGIzSmhaMlV1WTI5dElpd2lhV0YwSWpveE56TXhNak0wTlRZM0xDSmxlSEFpT2pFM016RXlNems1Tmpjc0luTmpiM0JsSWpvaWIySnFaV04wTFhKbFlXUXRkM0pwZEdVaUxDSndZWFJvY3lJNmV5SndjbVZtYVhoUVlYUm9jeUk2V3lKdmQyNWxjaTB5THlKZExDSnZZbXBsWTNSUVlYUm9jeUk2VzExOWZRLmxFS2tST0NwTkxBOHNUdU5GUkZXRmw1UFZjZUZjd3RNRVpxTlhWZk5ZUG8=",
		},
		{
			name:   "read",
			grant:  Grant{Access: AccessRead, IndexerID: 2, TTL: 43200 * time.Second},
			secret: "7e9fd2025683b4dacedb944cd1e727a5cc00495d5fbd4dfd492fbcaf2de86fc0",
			token:  "and0L2V5SmhiR2NpT2lKSVV6STFOaUlzSW5SNWNDSTZJa3BYVkNKOS5leUppZFdOclpYUWlPaUp6YVMxaVlXTnJkWEF0WlhoaGJYQnNaU0lzSW5OMVlpSTZJakF4TWpNME5UWTNPRGxoWW1Oa1pXWXdNVEl6TkRVMk56ZzVZV0pqWkdWbUlpd2lhWE56SWpvaWNHRnlaVzUwYTJWNWFXUXdNREF3SWl3aVlYVmtJam9pTURFeU16UTFOamM0T1dGaVkyUmxaakF4TWpNME5UWTNPRGxoWW1Oa1pXWXVjakl1WTJ4dmRXUm1iR0Z5WlhOMGIzSmhaMlV1WTI5dElpd2lhV0YwSWpveE56TXhNak0wTlRZM0xDSmxlSEFpT2pFM016RXlOemMzTmpjc0luTmpiM0JsSWpvaWIySnFaV04wTFhKbFlXUXRiMjVzZVNKOS5yaElKQmhkXzJLWGxET21yXzk4RWtaNndZbmdtTW1kWTVkNlNwNFJHc0Rr",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := testSigner.Mint(tc.grant, now)
			if err != nil {
				t.Fatal(err)
			}
			if got.AccessKeyID != "parentkeyid0000" || got.SecretAccessKey != tc.secret || got.SessionToken != tc.token {
				t.Fatalf("mint = %q %q %q, want the reference values", got.AccessKeyID, got.SecretAccessKey, got.SessionToken)
			}
			if want := time.Unix(1731234567, 0).Add(tc.grant.TTL).UTC(); !got.ExpiresAt.Equal(want) {
				t.Fatalf("expires_at = %s, want %s", got.ExpiresAt, want)
			}
			if got.BucketURL != "https://"+testAccount+".r2.cloudflarestorage.com/"+testBucket {
				t.Fatalf("bucket_url = %s", got.BucketURL)
			}
		})
	}
}

// decodeJWTClaims returns the claims of a minted session token.
func decodeJWTClaims(t *testing.T, sessionToken string) map[string]any {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(sessionToken)
	if err != nil || !strings.HasPrefix(string(raw), "jwt/") {
		t.Fatalf("session token is not base64(jwt/...): %v", err)
	}
	parts := strings.Split(strings.TrimPrefix(string(raw), "jwt/"), ".")
	if len(parts) != 3 {
		t.Fatalf("JWT has %d parts", len(parts))
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatal(err)
	}
	return claims
}

func TestMintScopes(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	write, err := testSigner.Mint(Grant{Access: AccessWrite, IndexerID: 7, TTL: time.Hour}, now)
	if err != nil {
		t.Fatal(err)
	}
	claims := decodeJWTClaims(t, write.SessionToken)
	if claims["scope"] != ScopeReadWrite || fmt.Sprint(claims["paths"]) != "map[objectPaths:[] prefixPaths:[owner-7/]]" {
		t.Fatalf("write claims = %v", claims)
	}
	if claims["bucket"] != testBucket || claims["sub"] != testAccount || claims["iss"] != "parentkeyid0000" ||
		claims["aud"] != testAccount+".r2.cloudflarestorage.com" {
		t.Fatalf("write claims = %v", claims)
	}
	read, err := testSigner.Mint(Grant{Access: AccessRead, IndexerID: 7, TTL: time.Hour}, now)
	if err != nil {
		t.Fatal(err)
	}
	claims = decodeJWTClaims(t, read.SessionToken)
	if _, ok := claims["paths"]; ok || claims["scope"] != ScopeReadOnly {
		t.Fatalf("read claims = %v", claims)
	}
}

func TestMintCapsTTL(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	got, err := testSigner.Mint(Grant{Access: AccessRead, TTL: 48 * time.Hour}, now)
	if err != nil {
		t.Fatal(err)
	}
	if !got.ExpiresAt.Equal(now.Add(MaxTTL)) {
		t.Fatalf("expires_at = %s, want now + 12h", got.ExpiresAt)
	}
	if exp := decodeJWTClaims(t, got.SessionToken)["exp"]; exp != float64(now.Add(MaxTTL).Unix()) {
		t.Fatalf("exp = %v", exp)
	}
	if _, err := testSigner.Mint(Grant{Access: AccessRead, TTL: 0}, now); err == nil {
		t.Fatal("zero ttl minted")
	}
	if _, err := (LocalSigner{}).Mint(Grant{Access: AccessRead, TTL: time.Hour}, now); err == nil {
		t.Fatal("unconfigured signer minted")
	}
}

func TestValidateTTL(t *testing.T) {
	for ttl, ok := range map[time.Duration]bool{
		MaxTTL:                       true,
		MaxTTL + time.Second:         false,
		MinTTL:                       true,
		MinTTL - time.Second:         false,
		90*time.Minute + time.Second: true,
		time.Hour + time.Millisecond: false,
		0:                            false,
	} {
		if err := ValidateTTL(ttl); (err == nil) != ok {
			t.Errorf("ValidateTTL(%s) = %v, want ok=%v", ttl, err, ok)
		}
	}
}

func TestCredentialStringRedacts(t *testing.T) {
	credential, err := testSigner.Mint(Grant{Access: AccessWrite, IndexerID: 1, TTL: time.Hour}, time.Unix(1_800_000_000, 0))
	if err != nil {
		t.Fatal(err)
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		out := fmt.Sprintf(format, credential)
		if strings.Contains(out, credential.SecretAccessKey) || strings.Contains(out, credential.SessionToken) {
			t.Fatalf("%s leaks the credential: %s", format, out)
		}
	}
}
