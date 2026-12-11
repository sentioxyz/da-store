package sibackupbroker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/internal/es256k"
)

// maxBodyBytes bounds the request body: {"request":"<JWS of at most 4 KiB>"}.
const maxBodyBytes = MaxRequestBytes + 64

// DefaultRegistryTimeout bounds the registry reads of one request.
const DefaultRegistryTimeout = 10 * time.Second

// Config wires a Broker. Every field but Now, Logger, Registerer and
// RegistryTimeout is required.
type Config struct {
	Verifier *Verifier
	Registry Registry
	// Allowlist is the static SI owner set (§14), checked in addition to the
	// registry, never instead.
	Allowlist map[uint64]bool
	Quota     *Quota
	Limiter   *RateLimiter
	Minter    Minter
	WriteTTL  time.Duration
	ReadTTL   time.Duration

	RegistryTimeout time.Duration
	Logger          *log.Logger
	Registerer      prometheus.Registerer
	Now             func() time.Time
}

// Broker serves POST /v1/credentials, GET /healthz and GET /readyz.
type Broker struct {
	cfg       Config
	ready     atomic.Bool
	decisions *prometheus.CounterVec
}

// New validates cfg and returns a broker.
func New(cfg Config) (*Broker, error) {
	switch {
	case cfg.Verifier == nil, cfg.Registry == nil, cfg.Quota == nil, cfg.Limiter == nil, cfg.Minter == nil:
		return nil, errors.New("sibackupbroker: verifier, registry, quota, limiter and minter are required")
	case len(cfg.Allowlist) == 0:
		return nil, errors.New("sibackupbroker: the SI owner allowlist is empty")
	}
	for name, ttl := range map[string]time.Duration{"write": cfg.WriteTTL, "read": cfg.ReadTTL} {
		if err := ValidateTTL(ttl); err != nil {
			return nil, fmt.Errorf("sibackupbroker: %s ttl: %w", name, err)
		}
	}
	if cfg.RegistryTimeout <= 0 {
		cfg.RegistryTimeout = DefaultRegistryTimeout
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = log.New(io.Discard, "", 0)
	}
	b := &Broker{
		cfg: cfg,
		decisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "si_backup_broker_decisions_total",
			Help: "Credential requests by access (write, read or unknown) and outcome (minted or a reason code).",
		}, []string{"access", "outcome"}),
	}
	if cfg.Registerer != nil {
		if err := cfg.Registerer.Register(b.decisions); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// MinTTL is the shortest credential lifetime accepted in configuration (R1
// measured 60 s working).
const MinTTL = time.Minute

// ValidateTTL checks a configured credential lifetime: whole seconds,
// between MinTTL and MaxTTL.
func ValidateTTL(ttl time.Duration) error {
	switch {
	case ttl < MinTTL:
		return fmt.Errorf("%s is below %s", ttl, MinTTL)
	case ttl > MaxTTL:
		return fmt.Errorf("%s is above the %s cap", ttl, MaxTTL)
	case ttl%time.Second != 0:
		return fmt.Errorf("%s is not whole seconds", ttl)
	}
	return nil
}

// Ready reports whether the registry has answered at least once.
func (b *Broker) Ready() bool { return b.ready.Load() }

// WaitReady pings the registry every interval until it answers or ctx ends.
func (b *Broker) WaitReady(ctx context.Context, interval time.Duration) {
	for !b.ready.Load() {
		pingCtx, cancel := context.WithTimeout(ctx, b.cfg.RegistryTimeout)
		err := b.cfg.Registry.Ping(pingCtx)
		cancel()
		if err == nil {
			b.ready.Store(true)
			return
		}
		if ctx.Err() != nil {
			return
		}
		b.cfg.Logger.Printf("registry not reachable yet: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

// Handler is the broker's HTTP API (§14). /metrics is served on its own
// listener by the command.
func (b *Broker) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/credentials", b.serveCredentials)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeText(w, http.StatusOK, "ok\n")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !b.ready.Load() {
			writeText(w, http.StatusServiceUnavailable, "registry not reachable yet\n")
			return
		}
		writeText(w, http.StatusOK, "ok\n")
	})
	return mux
}

// credentialResponse is the 200 body of §14.
type credentialResponse struct {
	BucketURL       string `json:"bucket_url"`
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token"`
	ExpiresAt       string `json:"expires_at"`
}

type requestBody struct {
	Request *string `json:"request"`
}

// decision is what one request logs and counts.
type decision struct {
	indexerID *uint64
	signer    string
	access    Access
	outcome   string
	detail    string
	ttl       time.Duration
}

func (b *Broker) serveCredentials(w http.ResponseWriter, r *http.Request) {
	d, credential := b.decide(r)
	b.record(d)
	if d.outcome != OutcomeMinted {
		writeJSON(w, statusOf(d.outcome), map[string]string{"error": d.outcome})
		return
	}
	writeJSON(w, http.StatusOK, credentialResponse{
		BucketURL:       credential.BucketURL,
		AccessKeyID:     credential.AccessKeyID,
		SecretAccessKey: credential.SecretAccessKey,
		SessionToken:    credential.SessionToken,
		ExpiresAt:       credential.ExpiresAt.UTC().Format(time.RFC3339),
	})
}

func (b *Broker) decide(r *http.Request) (decision, Credential) {
	refuse := func(d decision, code, detail string) (decision, Credential) {
		d.outcome, d.detail = code, detail
		return d, Credential{}
	}
	var d decision
	if r.Method != http.MethodPost {
		return refuse(d, CodeMalformed, "method "+r.Method)
	}
	if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
		return refuse(d, CodeMalformed, "content type must be application/json")
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		return refuse(d, CodeMalformed, "read body: "+err.Error())
	}
	if len(raw) > maxBodyBytes {
		return refuse(d, CodeMalformed, "body too large")
	}
	var body requestBody
	if err := es256k.StrictUnmarshal(raw, &body); err != nil || body.Request == nil {
		return refuse(d, CodeMalformed, "body must be {\"request\":\"<compact JWS>\"}")
	}

	// 1. JWS, purpose, network, skew, nonce (not yet recorded).
	verified, err := b.cfg.Verifier.Verify(*body.Request)
	claims := verified.Claims
	if claims.Access != "" {
		// Claimed, and checked to be write or read (a bounded metric label).
		d.indexerID, d.signer, d.access = &claims.IndexerID, verified.Signer, claims.Access
	}
	if err != nil {
		var refusal *Error
		errors.As(err, &refusal)
		return refuse(d, refusal.Code, refusal.Detail)
	}

	// 2. IndexerRegistry at the latest block.
	ctx, cancel := context.WithTimeout(r.Context(), b.cfg.RegistryTimeout)
	defer cancel()
	active, err := b.cfg.Registry.IsActiveIndexer(ctx, claims.IndexerID)
	if err != nil {
		return refuse(d, CodeRegistryUnavailable, "isActiveIndexer: "+err.Error())
	}
	b.ready.Store(true)
	if !active {
		return refuse(d, CodeInactive, "isActiveIndexer is false")
	}
	isSigner, err := b.cfg.Registry.IsIndexerSigner(ctx, claims.IndexerID, verified.Signer)
	if err != nil {
		return refuse(d, CodeRegistryUnavailable, "isIndexerSigner: "+err.Error())
	}
	if !isSigner {
		return refuse(d, CodeNotSigner, "isIndexerSigner is false for "+verified.Signer)
	}
	// 3. SI owner (static allowlist), before the nonce is recorded: only
	// allowlisted, registered indexers occupy the replay set, each bounded
	// by MaxLiveNoncesPerIndexer.
	if !b.cfg.Allowlist[claims.IndexerID] {
		return refuse(d, CodeNotSIOwner, "not in the SI owner allowlist")
	}
	if err := b.cfg.Verifier.Commit(verified); err != nil {
		var e *Error
		if errors.As(err, &e) {
			return refuse(d, e.Code, e.Detail)
		}
		return refuse(d, CodeReplay, err.Error())
	}

	// 4. Quota, write only.
	if claims.Access == AccessWrite {
		if exceeded, _ := b.cfg.Quota.Exceeded(claims.IndexerID); exceeded {
			return refuse(d, CodeQuota, "owner prefix is above the quota")
		}
	}

	// 5. Rate limit, consumed only by a credential that is then minted.
	now := b.cfg.Now()
	if !b.cfg.Limiter.Take(claims.IndexerID, claims.Access, now) {
		return refuse(d, CodeRateLimited, "per-indexer daily limit reached")
	}

	grant := Grant{Access: claims.Access, IndexerID: claims.IndexerID, TTL: b.cfg.ReadTTL}
	if claims.Access == AccessWrite {
		grant.TTL = b.cfg.WriteTTL
	}
	credential, err := b.cfg.Minter.Mint(grant, now)
	if err != nil {
		return refuse(d, OutcomeInternal, "mint: "+err.Error())
	}
	d.outcome, d.ttl = OutcomeMinted, credential.ExpiresAt.Sub(time.Unix(now.Unix(), 0))
	return d, credential
}

// record logs one line per decision and counts it. It never logs the
// request, a secret or a token.
func (b *Broker) record(d decision) {
	access := string(d.access)
	if access == "" {
		access = "unknown"
	}
	b.decisions.WithLabelValues(access, d.outcome).Inc()
	indexer := "-"
	if d.indexerID != nil {
		indexer = strconv.FormatUint(*d.indexerID, 10)
	}
	ttl := "-"
	if d.outcome == OutcomeMinted {
		ttl = strconv.FormatInt(int64(d.ttl/time.Second), 10) + "s"
	}
	line := fmt.Sprintf("credential decision indexer_id=%s access=%s outcome=%s ttl=%s", indexer, access, d.outcome, ttl)
	if d.signer != "" {
		line += " signer=" + d.signer
	}
	if d.detail != "" {
		line += fmt.Sprintf(" detail=%q", d.detail)
	}
	b.cfg.Logger.Print(line)
}

func statusOf(code string) int {
	switch code {
	case CodeMalformed:
		return http.StatusBadRequest
	case CodeRateLimited:
		return http.StatusTooManyRequests
	case CodeRegistryUnavailable:
		return http.StatusServiceUnavailable
	case OutcomeInternal:
		return http.StatusInternalServerError
	default:
		return http.StatusForbidden
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeText(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}
