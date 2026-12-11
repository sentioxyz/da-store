package sibackupbroker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sentioxyz/da-store/da/internal/es256k"
)

const testNetwork = "sentio-devnet2"

func testKey(seed byte) *secp256k1.PrivateKey {
	return secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
}

func addressOf(key *secp256k1.PrivateKey) string { return es256k.Address(key.PubKey()) }

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// fakeRegistry answers from maps; err makes every call fail.
type fakeRegistry struct {
	mu      sync.Mutex
	active  map[uint64]bool
	signers map[uint64]string
	err     error
	calls   int
}

func (f *fakeRegistry) IsActiveIndexer(_ context.Context, id uint64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return false, f.err
	}
	return f.active[id], nil
}

func (f *fakeRegistry) IsIndexerSigner(_ context.Context, id uint64, signer string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return false, f.err
	}
	return f.active[id] && f.signers[id] == signer, nil
}

func (f *fakeRegistry) Ping(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

func (f *fakeRegistry) setErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

type fakeSizer struct {
	mu    sync.Mutex
	sizes map[string]uint64
	err   error
}

func (f *fakeSizer) PrefixBytes(_ context.Context, prefix string) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return 0, f.err
	}
	return f.sizes[prefix], nil
}

type harness struct {
	t        *testing.T
	clock    *clock
	registry *fakeRegistry
	sizer    *fakeSizer
	quota    *Quota
	broker   *Broker
	handler  http.Handler
	metrics  *prometheus.Registry
	logs     *bytes.Buffer
	nonce    int
}

// Indexers 0..3 are active with signer keys 1..4; 0, 1 and 2 are SI owners;
// indexer 9 is registered but inactive.
func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{
		t:     t,
		clock: &clock{now: time.Unix(1_800_000_000, 0)},
		registry: &fakeRegistry{
			active:  map[uint64]bool{0: true, 1: true, 2: true, 3: true, 9: false},
			signers: map[uint64]string{},
		},
		sizer:   &fakeSizer{sizes: map[string]uint64{}},
		metrics: prometheus.NewRegistry(),
		logs:    &bytes.Buffer{},
	}
	for id := uint64(0); id <= 3; id++ {
		h.registry.signers[id] = addressOf(testKey(byte(id + 1)))
	}
	h.registry.signers[9] = addressOf(testKey(10))
	logger := log.New(h.logs, "", 0)
	var err error
	h.quota, err = NewQuota(1000, []uint64{0, 1, 2}, h.sizer, logger, h.metrics)
	if err != nil {
		t.Fatal(err)
	}
	h.broker, err = New(Config{
		Verifier:   NewVerifier(testNetwork, h.clock.Now),
		Registry:   h.registry,
		Allowlist:  map[uint64]bool{0: true, 1: true, 2: true},
		Quota:      h.quota,
		Limiter:    NewRateLimiter(DefaultWritePerDay, DefaultReadPerDay),
		Minter:     testSigner,
		WriteTTL:   90 * time.Minute,
		ReadTTL:    MaxTTL,
		Logger:     logger,
		Registerer: h.metrics,
		Now:        h.clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	h.handler = h.broker.Handler()
	return h
}

func (h *harness) claims(indexer uint64, access Access) Claims {
	h.nonce++
	return Claims{
		Purpose: Purpose, NetworkID: testNetwork, IndexerID: indexer, Access: access,
		IssuedAt: h.clock.Now().Unix(), Nonce: fmt.Sprintf("%032x", h.nonce),
	}
}

func (h *harness) sign(key *secp256k1.PrivateKey, payload any) string {
	h.t.Helper()
	token, err := es256k.Sign(key, payload)
	if err != nil {
		h.t.Fatal(err)
	}
	return token
}

// request signs claims with the indexer's registered key.
func (h *harness) request(indexer uint64, access Access) string {
	return h.sign(testKey(byte(indexer+1)), h.claims(indexer, access))
}

func (h *harness) post(body string) (int, map[string]string) {
	h.t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	return h.do(req)
}

func (h *harness) do(req *http.Request) (int, map[string]string) {
	h.t.Helper()
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	var out map[string]string
	if strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			h.t.Fatalf("response %q: %v", rec.Body.String(), err)
		}
	}
	return rec.Code, out
}

func (h *harness) postToken(token string) (int, map[string]string) {
	body, _ := json.Marshal(map[string]string{"request": token})
	return h.post(string(body))
}

func (h *harness) expect(token string, status int, code string) {
	h.t.Helper()
	gotStatus, out := h.postToken(token)
	if gotStatus != status || out["error"] != code || len(out) != 1 {
		h.t.Fatalf("status %d body %v, want %d {error:%s}", gotStatus, out, status, code)
	}
}

func (h *harness) decisions(access, outcome string) float64 {
	return testutil.ToFloat64(h.broker.decisions.WithLabelValues(access, outcome))
}

func TestMintWrite(t *testing.T) {
	h := newHarness(t)
	status, out := h.postToken(h.request(2, AccessWrite))
	if status != http.StatusOK {
		t.Fatalf("status %d %v", status, out)
	}
	if out["bucket_url"] != "https://"+testAccount+".r2.cloudflarestorage.com/"+testBucket || out["access_key_id"] != "parentkeyid0000" ||
		len(out["secret_access_key"]) != 64 || out["session_token"] == "" || len(out) != 5 {
		t.Fatalf("response %v", out)
	}
	if want := h.clock.Now().Add(90 * time.Minute).UTC().Format(time.RFC3339); out["expires_at"] != want {
		t.Fatalf("expires_at %s, want %s", out["expires_at"], want)
	}
	claims := decodeJWTClaims(t, out["session_token"])
	if claims["scope"] != ScopeReadWrite || fmt.Sprint(claims["paths"]) != "map[objectPaths:[] prefixPaths:[owner-2/]]" {
		t.Fatalf("credential claims %v", claims)
	}
	if h.decisions("write", OutcomeMinted) != 1 {
		t.Fatal("minted write not counted")
	}
	line := h.logs.String()
	if !strings.Contains(line, "indexer_id=2 access=write outcome=minted ttl=5400s") {
		t.Fatalf("log %q", line)
	}
	for _, secret := range []string{out["secret_access_key"], out["session_token"], "parentsecret0000"} {
		if strings.Contains(line, secret) {
			t.Fatal("log leaks a secret")
		}
	}
}

func TestMintRead(t *testing.T) {
	h := newHarness(t)
	status, out := h.postToken(h.request(0, AccessRead))
	if status != http.StatusOK {
		t.Fatalf("status %d %v", status, out)
	}
	if want := h.clock.Now().Add(MaxTTL).UTC().Format(time.RFC3339); out["expires_at"] != want {
		t.Fatalf("expires_at %s, want %s", out["expires_at"], want)
	}
	claims := decodeJWTClaims(t, out["session_token"])
	if _, scoped := claims["paths"]; scoped || claims["scope"] != ScopeReadOnly {
		t.Fatalf("credential claims %v", claims)
	}
}

func TestRefusals(t *testing.T) {
	h := newHarness(t)
	key2 := testKey(3)
	with := func(edit func(*Claims)) string {
		c := h.claims(2, AccessWrite)
		edit(&c)
		return h.sign(key2, c)
	}
	cases := []struct {
		name   string
		token  string
		status int
		code   string
	}{
		{"not a JWS", "not.a.jws", 400, CodeMalformed},
		{"oversized", strings.Repeat("a", MaxRequestBytes+1), 400, CodeMalformed},
		{"unknown claim", h.sign(key2, map[string]any{"purpose": Purpose, "network_id": testNetwork, "indexer_id": 2, "access": "write", "iat": h.clock.Now().Unix(), "nonce": strings.Repeat("a", 32), "extra": 1}), 400, CodeMalformed},
		{"missing indexer_id", h.sign(key2, map[string]any{"purpose": Purpose, "network_id": testNetwork, "access": "write", "iat": h.clock.Now().Unix(), "nonce": strings.Repeat("b", 32)}), 400, CodeMalformed},
		{"negative indexer_id", h.sign(key2, map[string]any{"purpose": Purpose, "network_id": testNetwork, "indexer_id": -1, "access": "write", "iat": h.clock.Now().Unix(), "nonce": strings.Repeat("c", 32)}), 400, CodeMalformed},
		{"bad access", with(func(c *Claims) { c.Access = "admin" }), 400, CodeMalformed},
		{"uppercase nonce", with(func(c *Claims) { c.Nonce = strings.Repeat("A", 32) }), 400, CodeMalformed},
		{"short nonce", with(func(c *Claims) { c.Nonce = "abcd" }), 400, CodeMalformed},
		{"purpose", with(func(c *Claims) { c.Purpose = "si-backup-credential-v2" }), 403, CodePurpose},
		{"network", with(func(c *Claims) { c.NetworkID = "sentio-mainnet" }), 403, CodeNetwork},
		{"skew past", with(func(c *Claims) { c.IssuedAt -= int64(MaxSkew/time.Second) + 1 }), 403, CodeSkew},
		{"skew future", with(func(c *Claims) { c.IssuedAt += int64(MaxSkew/time.Second) + 1 }), 403, CodeSkew},
		{"not signer", h.sign(testKey(4), h.claims(2, AccessWrite)), 403, CodeNotSigner},
		{"inactive", h.sign(testKey(10), h.claims(9, AccessRead)), 403, CodeInactive},
		{"unknown indexer", h.sign(testKey(50), h.claims(50, AccessRead)), 403, CodeInactive},
		{"not SI owner", h.request(3, AccessRead), 403, CodeNotSIOwner},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h.t = t
			h.expect(tc.token, tc.status, tc.code)
		})
	}
	if h.decisions("write", OutcomeMinted)+h.decisions("read", OutcomeMinted) != 0 {
		t.Fatal("a refused request minted")
	}
	if h.decisions("unknown", CodeMalformed) != 8 || h.decisions("write", CodeSkew) != 2 || h.decisions("read", CodeNotSIOwner) != 1 {
		t.Fatalf("refusals not counted by access and outcome: %v %v %v", h.decisions("unknown", CodeMalformed), h.decisions("write", CodeSkew), h.decisions("read", CodeNotSIOwner))
	}
}

func TestSkewEdgeAccepted(t *testing.T) {
	h := newHarness(t)
	c := h.claims(1, AccessRead)
	c.IssuedAt -= int64(MaxSkew / time.Second)
	if status, out := h.postToken(h.sign(testKey(2), c)); status != 200 {
		t.Fatalf("iat at the skew edge: %d %v", status, out)
	}
}

func TestMalformedBodies(t *testing.T) {
	h := newHarness(t)
	token := h.request(2, AccessWrite)
	for name, body := range map[string]string{
		"not JSON":       "request=" + token,
		"unknown field":  `{"request":"` + token + `","jws":"x"}`,
		"missing field":  `{}`,
		"wrong type":     `{"request":1}`,
		"trailing data":  `{"request":"` + token + `"}{}`,
		"oversized body": `{"request":"` + strings.Repeat("a", 2*MaxRequestBytes) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			status, out := h.post(body)
			if status != 400 || out["error"] != CodeMalformed {
				t.Fatalf("%d %v", status, out)
			}
			if strings.Contains(fmt.Sprint(out), token) {
				t.Fatal("response echoes the request")
			}
		})
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/credentials", strings.NewReader(`{"request":"`+token+`"}`))
	req.Header.Set("Content-Type", "text/plain")
	if status, out := h.do(req); status != 400 || out["error"] != CodeMalformed {
		t.Fatalf("content type: %d %v", status, out)
	}
	req = httptest.NewRequest(http.MethodGet, "/v1/credentials", nil)
	if status, out := h.do(req); status != 400 || out["error"] != CodeMalformed {
		t.Fatalf("GET: %d %v", status, out)
	}
	// The token itself was never consumed.
	if status, _ := h.postToken(token); status != 200 {
		t.Fatalf("valid request after malformed bodies: %d", status)
	}
	req = httptest.NewRequest(http.MethodPost, "/v1/credentials", strings.NewReader(`{"request":"`+h.request(2, AccessRead)+`"}`))
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	if status, out := h.do(req); status != 200 {
		t.Fatalf("content type with charset: %d %v", status, out)
	}
}

func TestReplay(t *testing.T) {
	h := newHarness(t)
	token := h.request(1, AccessRead)
	if status, _ := h.postToken(token); status != 200 {
		t.Fatal("first use refused")
	}
	h.expect(token, 403, CodeReplay)
	// Still a replay at the end of the window; past it, the skew check refuses.
	h.clock.Advance(MaxSkew)
	h.expect(token, 403, CodeReplay)
	h.clock.Advance(time.Second)
	h.expect(token, 403, CodeSkew)
	// A non-owner is refused before its nonce is recorded, so it never
	// occupies the replay set.
	other := h.request(3, AccessRead)
	h.expect(other, 403, CodeNotSIOwner)
	h.expect(other, 403, CodeNotSIOwner)
	if n := h.broker.cfg.Verifier.perIndexer[3]; n != 0 {
		t.Fatalf("non-owner holds %d nonces in the replay set", n)
	}
}

func TestReplaySetBoundedPerIndexer(t *testing.T) {
	h := newHarness(t)
	v := h.broker.cfg.Verifier
	// Fill indexer 1's live nonces directly (minting would hit the daily
	// rate limit first), then the next request is refused, not recorded.
	for i := 0; i < MaxLiveNoncesPerIndexer; i++ {
		c := h.claims(1, AccessRead)
		if err := v.Commit(Verified{Claims: c}); err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
	}
	h.expect(h.request(1, AccessRead), 429, CodeRateLimited)
	if n := len(v.nonces); n != MaxLiveNoncesPerIndexer {
		t.Fatalf("replay set grew past the cap: %d", n)
	}
	// Another indexer is unaffected.
	if status, _ := h.postToken(h.request(2, AccessRead)); status != 200 {
		t.Fatalf("indexer 2 refused: %d", status)
	}
	// Once the window passes, the expired nonces are pruned and indexer 1
	// is admitted again.
	h.clock.Advance(MaxSkew + time.Second)
	if status, _ := h.postToken(h.request(1, AccessRead)); status != 200 {
		t.Fatalf("indexer 1 not readmitted after the window: %d", status)
	}
	if n, live := len(v.nonces), v.perIndexer[1]; n != 1 || live != 1 {
		t.Fatalf("after pruning: %d nonces, %d live for indexer 1", n, live)
	}
}

func TestPruneIsAmortized(t *testing.T) {
	h := newHarness(t)
	v := h.broker.cfg.Verifier
	c := h.claims(0, AccessRead)
	if err := v.Commit(Verified{Claims: c}); err != nil {
		t.Fatal(err)
	}
	// The first commit scanned and set the next scan pruneInterval ahead.
	// Past the window (longer than pruneInterval), the next commit scans:
	// the expired nonce is gone, one live nonce remains.
	h.clock.Advance(MaxSkew + time.Second)
	if err := v.Commit(Verified{Claims: h.claims(1, AccessRead)}); err != nil {
		t.Fatal(err)
	}
	if len(v.nonces) != 1 {
		t.Fatalf("want 1 nonce after a due prune, got %d", len(v.nonces))
	}
	// Within the interval, a commit does not scan again.
	h.clock.Advance(time.Second)
	if err := v.Commit(Verified{Claims: h.claims(2, AccessRead)}); err != nil {
		t.Fatal(err)
	}
	if !v.nextPrune.After(h.clock.Now()) {
		t.Fatal("prune ran again before its interval")
	}
}

func TestReplayConcurrent(t *testing.T) {
	h := newHarness(t)
	token := h.request(0, AccessRead)
	var wg sync.WaitGroup
	statuses := make(chan int, 16)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body, _ := json.Marshal(map[string]string{"request": token})
			req := httptest.NewRequest(http.MethodPost, "/v1/credentials", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.handler.ServeHTTP(rec, req)
			statuses <- rec.Code
		}()
	}
	wg.Wait()
	close(statuses)
	ok := 0
	for status := range statuses {
		if status == 200 {
			ok++
		} else if status != 403 {
			t.Fatalf("status %d", status)
		}
	}
	if ok != 1 {
		t.Fatalf("%d of 16 concurrent replays minted, want 1", ok)
	}
}

func TestRegistryUnavailable(t *testing.T) {
	h := newHarness(t)
	h.registry.setErr(errors.New("dial tcp: connection refused"))
	token := h.request(2, AccessWrite)
	h.expect(token, 503, CodeRegistryUnavailable)
	// Nothing was consumed: the same request succeeds once the registry is back.
	h.registry.setErr(nil)
	if status, out := h.postToken(token); status != 200 {
		t.Fatalf("retry after registry recovery: %d %v", status, out)
	}
}

func TestRateLimit(t *testing.T) {
	h := newHarness(t)
	for i := range DefaultWritePerDay {
		if status, out := h.postToken(h.request(1, AccessWrite)); status != 200 {
			t.Fatalf("write %d: %d %v", i, status, out)
		}
		h.clock.Advance(time.Minute)
	}
	h.expect(h.request(1, AccessWrite), 429, CodeRateLimited)
	// Read has its own allowance, and other indexers are unaffected.
	if status, _ := h.postToken(h.request(1, AccessRead)); status != 200 {
		t.Fatal("read refused after the write limit")
	}
	if status, _ := h.postToken(h.request(2, AccessWrite)); status != 200 {
		t.Fatal("another indexer refused")
	}
	// The window slides: the first write leaves it 24h after it was minted.
	h.clock.Advance(RateWindow - time.Duration(DefaultWritePerDay)*time.Minute - time.Second)
	h.expect(h.request(1, AccessWrite), 429, CodeRateLimited)
	h.clock.Advance(time.Second)
	if status, out := h.postToken(h.request(1, AccessWrite)); status != 200 {
		t.Fatalf("write after the window slid: %d %v", status, out)
	}
	h.expect(h.request(1, AccessWrite), 429, CodeRateLimited)
}

func TestRateLimitReadDefault(t *testing.T) {
	l := NewRateLimiter(DefaultWritePerDay, DefaultReadPerDay)
	now := time.Unix(1_800_000_000, 0)
	for i := range DefaultReadPerDay {
		if !l.Take(0, AccessRead, now) {
			t.Fatalf("read %d refused", i)
		}
	}
	if l.Take(0, AccessRead, now) {
		t.Fatal("read 97 allowed")
	}
}

func TestQuota(t *testing.T) {
	h := newHarness(t)
	h.sizer.sizes["owner-2/"] = 1001
	h.sizer.sizes["owner-1/"] = 1000
	// Before the first poll the size is unknown: write is allowed.
	if testutil.ToFloat64(h.quota.quotaKnown) != 0 {
		t.Fatal("quota known before a poll")
	}
	if status, _ := h.postToken(h.request(2, AccessWrite)); status != 200 {
		t.Fatal("write refused before the first poll")
	}
	// A failed poll leaves it unknown.
	h.sizer.err = errors.New("list failed")
	if err := h.quota.Poll(context.Background()); err == nil {
		t.Fatal("poll error swallowed")
	}
	if status, _ := h.postToken(h.request(2, AccessWrite)); status != 200 {
		t.Fatal("write refused after a failed first poll")
	}
	h.sizer.err = nil
	if err := h.quota.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(h.quota.quotaKnown) != 1 || testutil.ToFloat64(h.quota.ownerBytes.WithLabelValues("2")) != 1001 {
		t.Fatal("quota metrics")
	}
	h.expect(h.request(2, AccessWrite), 403, CodeQuota)
	// Read is never subject to the quota; an owner at (not above) the limit may write.
	if status, _ := h.postToken(h.request(2, AccessRead)); status != 200 {
		t.Fatal("read refused by the quota")
	}
	if status, _ := h.postToken(h.request(1, AccessWrite)); status != 200 {
		t.Fatal("owner at the limit refused")
	}
	// A failed later poll keeps the last known size.
	h.sizer.err = errors.New("list failed")
	_ = h.quota.Poll(context.Background())
	h.expect(h.request(2, AccessWrite), 403, CodeQuota)
	if h.decisions("write", CodeQuota) != 2 {
		t.Fatal("quota refusals not counted")
	}
}

func TestQuotaRefusalDoesNotConsumeRate(t *testing.T) {
	h := newHarness(t)
	h.sizer.sizes["owner-0/"] = 5000
	if err := h.quota.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	for range DefaultWritePerDay + 1 {
		h.expect(h.request(0, AccessWrite), 403, CodeQuota)
	}
	h.sizer.sizes["owner-0/"] = 0
	if err := h.quota.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if status, _ := h.postToken(h.request(0, AccessWrite)); status != 200 {
		t.Fatal("quota refusals consumed the rate limit")
	}
}

func TestHealthAndReady(t *testing.T) {
	h := newHarness(t)
	get := func(path string) int {
		rec := httptest.NewRecorder()
		h.handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}
	h.registry.setErr(errors.New("down"))
	if get("/healthz") != 200 || get("/readyz") != 503 {
		t.Fatal("before the registry answered")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	h.broker.WaitReady(ctx, time.Millisecond)
	cancel()
	if get("/readyz") != 503 {
		t.Fatal("ready while the registry is down")
	}
	h.registry.setErr(nil)
	h.broker.WaitReady(context.Background(), time.Millisecond)
	if get("/readyz") != 200 {
		t.Fatal("not ready after the registry answered")
	}
	// Ready stays once reached ("registry reachable once").
	h.registry.setErr(errors.New("down"))
	if get("/readyz") != 200 {
		t.Fatal("readiness dropped")
	}
}

func TestNewValidates(t *testing.T) {
	h := newHarness(t)
	base := h.broker.cfg
	base.Registerer = nil
	for name, edit := range map[string]func(*Config){
		"no registry":     func(c *Config) { c.Registry = nil },
		"empty allowlist": func(c *Config) { c.Allowlist = nil },
		"write ttl > 12h": func(c *Config) { c.WriteTTL = MaxTTL + time.Second },
		"read ttl > 12h":  func(c *Config) { c.ReadTTL = 13 * time.Hour },
		"zero write ttl":  func(c *Config) { c.WriteTTL = 0 },
	} {
		cfg := base
		edit(&cfg)
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// TestVerifierSignsReferenceShape pins the payload bytes Sign produces to the
// §14 key order, which the sentio-node signer must produce too.
func TestVerifierSignsReferenceShape(t *testing.T) {
	token, err := Sign(testKey(1), Claims{Purpose: Purpose, NetworkID: "n", IndexerID: 2, Access: AccessWrite, IssuedAt: 1731234567, Nonce: strings.Repeat("0", 32)})
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(token, ".")
	header, _ := base64.RawURLEncoding.DecodeString(parts[0])
	payload, _ := base64.RawURLEncoding.DecodeString(parts[1])
	if string(header) != `{"alg":"ES256K","typ":"JWT"}` {
		t.Fatalf("header %s", header)
	}
	if want := `{"purpose":"si-backup-credential-v1","network_id":"n","indexer_id":2,"access":"write","iat":1731234567,"nonce":"00000000000000000000000000000000"}`; string(payload) != want {
		t.Fatalf("payload %s", payload)
	}
	v := NewVerifier("n", func() time.Time { return time.Unix(1731234567, 0) })
	verified, err := v.Verify(token)
	if err != nil || verified.Signer != addressOf(testKey(1)) || verified.Claims.IndexerID != 2 {
		t.Fatalf("verify = %+v, %v", verified, err)
	}
}
