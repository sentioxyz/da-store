package server

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/objects"
	"github.com/sentioxyz/da-store/da/quota"
	"github.com/sentioxyz/da-store/da/usage"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Mode selects what a write policy does with a put that fails it.
type Mode string

const (
	// ModeOff skips the policy entirely.
	ModeOff Mode = "off"
	// ModeDryRun evaluates the policy and records metrics but refuses
	// nothing.
	ModeDryRun Mode = "dry_run"
	// ModeEnforce refuses a put that fails the policy.
	ModeEnforce Mode = "enforce"
)

// ParseMode maps a configured mode; empty is off.
func ParseMode(raw string) (Mode, error) {
	switch Mode(strings.ToLower(strings.TrimSpace(raw))) {
	case "", ModeOff:
		return ModeOff, nil
	case ModeDryRun:
		return ModeDryRun, nil
	case ModeEnforce:
		return ModeEnforce, nil
	default:
		return "", fmt.Errorf("mode must be off, dry_run or enforce (got %q)", raw)
	}
}

// WriteAuthConfig is the put authentication policy.
type WriteAuthConfig struct {
	Mode     Mode
	Verifier *writeauth.Verifier
}

// WriteQuotaConfig is the per-writer put rate quota. It applies only to
// authenticated writers.
type WriteQuotaConfig struct {
	Mode    Mode
	Limiter *quota.Limiter
}

// StoredBytesQuotaConfig caps the payload bytes each authenticated writer
// is charged for (see package usage): with GC on, the bytes of its live
// objects plus commits since the last sweep; with GC off, a lifetime budget.
type StoredBytesQuotaConfig struct {
	Mode   Mode
	Limit  uint64
	Ledger *usage.Ledger
}

// WriteQuarantineConfig refuses, or only counts, puts by an authenticated
// writer whose indexer is in the arbiter's quarantined_indexers.
type WriteQuarantineConfig struct {
	Mode Mode
	Set  *writeauth.Quarantine
}

func validateWritePolicy(auth WriteAuthConfig, limits WriteQuotaConfig, stored StoredBytesQuotaConfig, quarantine WriteQuarantineConfig) error {
	for name, mode := range map[string]Mode{"write auth": auth.Mode, "write quota": limits.Mode, "stored-bytes quota": stored.Mode, "write quarantine": quarantine.Mode} {
		if _, err := ParseMode(string(mode)); err != nil {
			return fmt.Errorf("da/server: %s: %w", name, err)
		}
	}
	if auth.Mode != ModeOff && auth.Mode != "" && auth.Verifier == nil {
		return errors.New("da/server: write auth needs a verifier")
	}
	if limits.Mode != ModeOff && limits.Mode != "" {
		if limits.Limiter == nil {
			return errors.New("da/server: write quota needs a limiter")
		}
		if auth.Mode == ModeOff || auth.Mode == "" {
			return errors.New("da/server: write quota keys on the authenticated writer; it needs write auth dry_run or enforce")
		}
	}
	if limits.Mode == ModeEnforce && auth.Mode != ModeEnforce {
		return errors.New("da/server: write quota enforce needs write auth enforce")
	}
	if stored.Mode != ModeOff && stored.Mode != "" {
		if stored.Ledger == nil || stored.Limit == 0 {
			return errors.New("da/server: stored-bytes quota needs a ledger and a non-zero limit")
		}
		if auth.Mode == ModeOff || auth.Mode == "" {
			return errors.New("da/server: stored-bytes quota keys on the authenticated writer; it needs write auth dry_run or enforce")
		}
	}
	if stored.Mode == ModeEnforce && auth.Mode != ModeEnforce {
		return errors.New("da/server: stored-bytes quota enforce needs write auth enforce")
	}
	if quarantine.Mode != ModeOff && quarantine.Mode != "" {
		if quarantine.Set == nil {
			return errors.New("da/server: write quarantine needs a quarantine set")
		}
		if auth.Mode == ModeOff || auth.Mode == "" {
			return errors.New("da/server: write quarantine keys on the authenticated writer; it needs write auth dry_run or enforce")
		}
	}
	if quarantine.Mode == ModeEnforce && auth.Mode != ModeEnforce {
		return errors.New("da/server: write quarantine enforce needs write auth enforce")
	}
	return nil
}

// anonymousLabel is the indexer label of a put without an authenticated
// writer. Only allowlisted indexer ids appear otherwise, so the label set is
// bounded.
const anonymousLabel = "anonymous"

// archiveLabel is the indexer label of a put authenticated by an Arbiter
// archive token (da-archive-put-v1); archiveConcurrencyKey is its
// concurrency bucket. The Arbiter is not an indexer: it has no rate quota,
// stored-bytes ledger entry or quarantine.
const (
	archiveLabel          = "arbiter_archive"
	archiveConcurrencyKey = "arbiter-archive"
)

// RetryAfterTrailer carries the milliseconds after which a put refused by
// the write quota may succeed.
const RetryAfterTrailer = "retry-after-ms"

// Refusal reasons, used as metric label values.
const (
	refusedUnauthenticated  = "unauthenticated"
	refusedPermissionDenied = "permission_denied"
	refusedUnavailable      = "allowlist_unavailable"
	// refusedAuthorityUnavailable: an archive put while the followed
	// release authority list is not loaded yet.
	refusedAuthorityUnavailable = "release_authority_unavailable"
	refusedConcurrency          = "concurrency"
	refusedQuarantined          = "quarantined"
	refusedQuotaPrefix          = "quota_"
)

// storedBytesDimension is the quota dimension label of the stored-bytes
// quota, next to the rate quota's puts and bytes.
const storedBytesDimension = "stored_bytes"

const authResultOK = "ok"
const authResultPayloadMismatch = "payload_mismatch"

// archiveResultPrefix prefixes the da_store_write_auth_total result of an
// archive token check (archive_ok, archive_malformed, archive_wrong_scope,
// archive_no_authority, archive_unavailable, archive_not_allowed,
// archive_stale, archive_payload_mismatch), so the existing label set and
// the da-put-v1 results are unchanged.
const archiveResultPrefix = "archive_"

type writeMetrics struct {
	puts          *prometheus.CounterVec
	bytes         *prometheus.CounterVec
	auth          *prometheus.CounterVec
	refused       *prometheus.CounterVec
	quotaExceeded *prometheus.CounterVec
	quarantined   *prometheus.CounterVec
}

func newWriteMetrics(registerer prometheus.Registerer) (*writeMetrics, error) {
	metrics := &writeMetrics{
		puts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_put_total",
			Help: "Put RPCs by writer and outcome (ok, deduplicated, rejected, refused, error).",
		}, []string{"indexer", "outcome"}),
		bytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_put_bytes_total",
			Help: "Payload bytes of successful puts by writer and kind (new, deduplicated).",
		}, []string{"indexer", "kind"}),
		auth: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_write_auth_total",
			Help: "Put token checks by result (ok, missing, malformed, not_allowed, stale, unavailable, payload_mismatch; archive tokens: archive_ok, archive_malformed, archive_wrong_scope, archive_no_authority, archive_unavailable, archive_not_allowed, archive_stale, archive_payload_mismatch), in dry_run and enforce.",
		}, []string{"result"}),
		refused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_put_refused_total",
			Help: "Puts refused before storing, by writer and reason (unauthenticated, permission_denied, allowlist_unavailable, release_authority_unavailable, quarantined, concurrency, quota_puts, quota_bytes, quota_stored_bytes).",
		}, []string{"indexer", "reason"}),
		quotaExceeded: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_write_quota_exceeded_total",
			Help: "Puts over the writer's quota by dimension (puts, bytes, stored_bytes), refused or not (dry_run).",
		}, []string{"indexer", "dimension"}),
		quarantined: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_write_quarantined_total",
			Help: "Puts by an authenticated writer whose indexer the arbiter lists in quarantined_indexers, refused (enforce) or not (dry_run).",
		}, []string{"indexer"}),
	}
	if registerer != nil {
		for _, collector := range []prometheus.Collector{metrics.puts, metrics.bytes, metrics.auth, metrics.refused, metrics.quotaExceeded, metrics.quarantined} {
			if err := registerer.Register(collector); err != nil {
				return nil, fmt.Errorf("da/server: register write metrics: %w", err)
			}
		}
	}
	return metrics, nil
}

// writer is the resolved identity of one put RPC.
type writer struct {
	label          string
	concurrencyKey string
	auth           *writeauth.Identity
	// archive is set instead of auth for an Arbiter archive put.
	archive *writeauth.ArchiveIdentity
}

// resolveWriter authenticates the put token in ctx. In enforce mode a
// failure is returned as a gRPC status; in dry_run it is recorded and the
// put proceeds as anonymous.
func (s *Server) resolveWriter(ctx context.Context) (*writer, error) {
	anonymous := &writer{label: anonymousLabel, concurrencyKey: peerKey(ctx)}
	if s.writeAuth.Mode == ModeOff || s.writeAuth.Mode == "" {
		return anonymous, nil
	}
	token := ""
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		values := md.Get(writeauth.MetadataKey)
		switch len(values) {
		case 0:
		case 1:
			token = values[0]
		default:
			token = "\x00multiple" // fails to parse: one token per put
		}
	}
	if writeauth.IsArchiveToken(token) {
		return s.resolveArchiveWriter(token, anonymous)
	}
	identity, err := s.writeAuth.Verifier.Verify(token)
	if err != nil {
		var authErr *writeauth.Error
		reason := writeauth.ReasonMalformed
		if errors.As(err, &authErr) {
			reason = authErr.Reason
		}
		s.metrics.auth.WithLabelValues(reason).Inc()
		if s.writeAuth.Mode != ModeEnforce {
			return anonymous, nil
		}
		if reason == writeauth.ReasonUnavailable {
			// No allowlist yet (its source has not answered since startup):
			// retryable, so writers back off instead of failing the write.
			s.metrics.refused.WithLabelValues(anonymousLabel, refusedUnavailable).Inc()
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		if reason == writeauth.ReasonNotAllowed {
			s.metrics.refused.WithLabelValues(anonymousLabel, refusedPermissionDenied).Inc()
			return nil, status.Error(codes.PermissionDenied, err.Error())
		}
		s.metrics.refused.WithLabelValues(anonymousLabel, refusedUnauthenticated).Inc()
		return nil, status.Error(codes.Unauthenticated, err.Error())
	}
	id := strconv.FormatUint(identity.Writer.IndexerID, 10)
	if err := s.checkQuarantine(identity.Writer.IndexerID, id); err != nil {
		return nil, err
	}
	return &writer{label: id, concurrencyKey: "indexer/" + id, auth: &identity}, nil
}

// resolveArchiveWriter authenticates an Arbiter archive put token against
// the ReleasePins authority list. Failures map like da-put-v1 ones: not
// loaded yet is retryable (Unavailable), a wrong signer or scope and a store
// without a release authority list are PermissionDenied, anything else is
// Unauthenticated. dry_run counts and proceeds as anonymous.
func (s *Server) resolveArchiveWriter(token string, anonymous *writer) (*writer, error) {
	var authorities writeauth.ArchiveAuthorities
	if mode := s.releaseAuth.Mode; mode != ModeOff && mode != "" && s.releaseAuth.Verifier != nil {
		authorities = s.releaseAuth.Verifier
	}
	identity, err := s.writeAuth.Verifier.VerifyArchive(token, authorities)
	if err != nil {
		var authErr *writeauth.Error
		reason := writeauth.ReasonMalformed
		if errors.As(err, &authErr) {
			reason = authErr.Reason
		}
		s.metrics.auth.WithLabelValues(archiveResultPrefix + reason).Inc()
		if s.writeAuth.Mode != ModeEnforce {
			return anonymous, nil
		}
		switch reason {
		case writeauth.ReasonUnavailable:
			s.metrics.refused.WithLabelValues(anonymousLabel, refusedAuthorityUnavailable).Inc()
			return nil, status.Error(codes.Unavailable, err.Error())
		case writeauth.ReasonNotAllowed, writeauth.ReasonWrongScope, writeauth.ReasonNoAuthority:
			s.metrics.refused.WithLabelValues(anonymousLabel, refusedPermissionDenied).Inc()
			return nil, status.Error(codes.PermissionDenied, err.Error())
		default:
			s.metrics.refused.WithLabelValues(anonymousLabel, refusedUnauthenticated).Inc()
			return nil, status.Error(codes.Unauthenticated, err.Error())
		}
	}
	return &writer{label: archiveLabel, concurrencyKey: archiveConcurrencyKey, archive: &identity}, nil
}

// checkQuarantine applies the write quarantine to an authenticated writer.
// A quarantined indexer's host refuses its own tables, and the arbiter
// refuses its statements, so a put from it stores bytes no statement will
// reference. The refusal is not retryable on a short clock: the indexer
// stays listed until it is released and its rejected parts are cleaned.
func (s *Server) checkQuarantine(indexerID uint64, label string) error {
	q := s.writeQuarantine
	if q.Mode == ModeOff || q.Mode == "" || !q.Set.Contains(indexerID) {
		return nil
	}
	s.metrics.quarantined.WithLabelValues(label).Inc()
	if q.Mode != ModeEnforce {
		return nil
	}
	s.metrics.refused.WithLabelValues(label, refusedQuarantined).Inc()
	return status.Errorf(codes.PermissionDenied, "indexer %s is quarantined by the arbiter; its puts are refused until it is released and its rejected parts are cleaned", label)
}

// putAdmission applies the token's content binding and the quota to one put.
type putAdmission struct {
	server *Server
	ctx    context.Context
	writer *writer
	length uint64
}

func (a *putAdmission) Authorize(header core.PutHeader) error {
	s := a.server
	a.length = header.PayloadLength
	if a.writer.archive != nil {
		return a.authorizeArchive(header)
	}
	if a.writer.auth == nil {
		return nil
	}
	if header.PayloadHash == a.writer.auth.PayloadHash && header.PayloadLength == a.writer.auth.PayloadLength {
		s.metrics.auth.WithLabelValues(authResultOK).Inc()
		return nil
	}
	s.metrics.auth.WithLabelValues(authResultPayloadMismatch).Inc()
	if s.writeAuth.Mode == ModeEnforce {
		s.metrics.refused.WithLabelValues(a.writer.label, refusedPermissionDenied).Inc()
		return status.Error(codes.PermissionDenied, "put token does not authorise this payload_hash and payload_length")
	}
	// dry_run: the token does not cover this content, so the put is not
	// attributed to the writer.
	a.writer.auth = nil
	a.writer.label = anonymousLabel
	return nil
}

// authorizeArchive applies an archive token's content binding. Archive puts
// are never charged: Charge skips a writer without an indexer identity.
func (a *putAdmission) authorizeArchive(header core.PutHeader) error {
	s := a.server
	if header.PayloadHash == a.writer.archive.PayloadHash && header.PayloadLength == a.writer.archive.PayloadLength {
		s.metrics.auth.WithLabelValues(archiveResultPrefix + authResultOK).Inc()
		return nil
	}
	s.metrics.auth.WithLabelValues(archiveResultPrefix + authResultPayloadMismatch).Inc()
	if s.writeAuth.Mode == ModeEnforce {
		s.metrics.refused.WithLabelValues(a.writer.label, refusedPermissionDenied).Inc()
		return status.Error(codes.PermissionDenied, "archive put token does not authorise this payload_hash and payload_length")
	}
	a.writer.archive = nil
	a.writer.label = anonymousLabel
	return nil
}

func (a *putAdmission) Charge(header core.PutHeader, exists bool) error {
	if a.writer.auth == nil {
		return nil
	}
	// The lifetime cap goes first, so a writer it refuses spends no rate
	// tokens. Only content not yet stored can add stored bytes.
	if !exists {
		if err := a.chargeStored(header); err != nil {
			return err
		}
	}
	s := a.server
	if s.writeQuota.Mode == ModeOff || s.writeQuota.Mode == "" {
		return nil
	}
	// Every put counts; bytes count only for content not yet stored, so
	// dedupe hits (lease refreshes, the SNode's re-put of an ingress put)
	// cost no byte quota.
	var bytes uint64
	if !exists {
		bytes = header.PayloadLength
	}
	decision := s.writeQuota.Limiter.Charge(a.writer.concurrencyKey, 1, bytes)
	if decision.Allowed {
		return nil
	}
	s.metrics.quotaExceeded.WithLabelValues(a.writer.label, decision.Dimension).Inc()
	if s.writeQuota.Mode != ModeEnforce {
		return nil
	}
	s.metrics.refused.WithLabelValues(a.writer.label, refusedQuotaPrefix+decision.Dimension).Inc()
	retryMS := max(decision.RetryAfter.Milliseconds(), 1)
	_ = grpc.SetTrailer(a.ctx, metadata.Pairs(RetryAfterTrailer, strconv.FormatInt(retryMS, 10)))
	return status.Errorf(codes.ResourceExhausted, "write quota exceeded for indexer %s (%s); retry after %s",
		a.writer.label, decision.Dimension, (time.Duration(retryMS) * time.Millisecond).String())
}

// chargeStored applies the stored-bytes cap to a put of new content. It is
// not back-pressure: waiting does not free stored bytes, so the refusal
// carries no retry-after trailer and says so in its message. A ledger that
// cannot be read admits the put (the failure is counted by the ledger).
func (a *putAdmission) chargeStored(header core.PutHeader) error {
	s := a.server
	q := s.storedQuota
	if q.Mode == ModeOff || q.Mode == "" {
		return nil
	}
	stored, err := q.Ledger.Stored(a.ctx, a.writer.auth.Writer.IndexerID)
	if err != nil {
		return nil
	}
	if stored <= q.Limit && header.PayloadLength <= q.Limit-stored {
		return nil
	}
	s.metrics.quotaExceeded.WithLabelValues(a.writer.label, storedBytesDimension).Inc()
	if q.Mode != ModeEnforce {
		return nil
	}
	s.metrics.refused.WithLabelValues(a.writer.label, refusedQuotaPrefix+storedBytesDimension).Inc()
	return status.Errorf(codes.ResourceExhausted,
		"stored-bytes quota exhausted for indexer %s: %d of %d bytes stored, this payload adds %d; retrying will not help until the limit is raised",
		a.writer.label, stored, q.Limit, header.PayloadLength)
}

// recordObject records ownership of a successfully put object before the
// result is sent. It returns the charge to apply, or the put error (the
// original one, or a wrapped core.ErrUnavailable when the record could not be
// written; the put is then retried by the client and charged once the record
// lands). With object records off it returns (nil, err) unchanged.
func (s *Server) recordObject(ctx context.Context, w *writer, result core.PutResult, err error) (*objects.Charge, error) {
	if err != nil || s.objects == nil || result.Code != core.PutCodeOK {
		return nil, err
	}
	id, ok := core.ParseRef(result.PayloadRef)
	if !ok {
		return nil, fmt.Errorf("object record: unparseable payload ref %q: %w", result.PayloadRef, core.ErrUnavailable)
	}
	var identity *uint64
	if w.auth != nil {
		identity = &w.auth.Writer.IndexerID
	}
	charge, recErr := s.objects.Record(ctx, id, identity)
	if recErr != nil {
		return nil, recErr
	}
	return &charge, nil
}

func (s *Server) recordPut(w *writer, result core.PutResult, length uint64, charge *objects.Charge, err error) {
	switch {
	case err != nil:
		if code := status.Code(err); code == codes.ResourceExhausted || code == codes.PermissionDenied || code == codes.Unauthenticated {
			s.metrics.puts.WithLabelValues(w.label, "refused").Inc()
			return
		}
		s.metrics.puts.WithLabelValues(w.label, "error").Inc()
	case result.Code != core.PutCodeOK:
		s.metrics.puts.WithLabelValues(w.label, "rejected").Inc()
	case result.Deduplicated:
		s.metrics.puts.WithLabelValues(w.label, "deduplicated").Inc()
		s.metrics.bytes.WithLabelValues(w.label, "deduplicated").Add(float64(length))
		s.applyStoredCharge(w, result, length, charge)
	default:
		s.metrics.puts.WithLabelValues(w.label, "ok").Inc()
		s.metrics.bytes.WithLabelValues(w.label, "new").Add(float64(length))
		s.applyStoredCharge(w, result, length, charge)
	}
}

// applyStoredCharge charges a successful put to the stored-bytes ledger. With
// object records on, the recorder decides (charge), so a retry after a failed
// record is still charged exactly once, stamped with the record's
// owner_since_ms for the GC cutoff. Without them, this put's upload
// committed the content, so its writer stored it first; a put that lost a
// concurrent first-put race reports Deduplicated and is not charged.
func (s *Server) applyStoredCharge(w *writer, result core.PutResult, length uint64, charge *objects.Charge) {
	if s.storedQuota.Mode == ModeOff || s.storedQuota.Mode == "" {
		return
	}
	if s.objects != nil {
		if charge != nil && charge.Charged {
			s.storedQuota.Ledger.Add(charge.Owner, length, charge.OwnerSinceMS)
		}
		return
	}
	if w.auth != nil && !result.Deduplicated {
		s.storedQuota.Ledger.Add(w.auth.Writer.IndexerID, length, 0)
	}
}
