package server

import (
	"errors"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/releaseauth"
)

// ReleaseAuthConfig verifies the authority slot of ReleasePins.
//
//   - off: authority_jws is only audit-logged.
//   - dry_run: every token is verified and counted, and an accepted
//     release_seq advances the key's watermark, but nothing is refused.
//   - enforce: a release whose token fails verification, carries no
//     release_seq, or is at or below the key's watermark is refused
//     UNAUTHORIZED; the byte-identical token last accepted for the key
//     returns OK without effect.
type ReleaseAuthConfig struct {
	Mode     Mode
	Verifier *releaseauth.Verifier
}

func validateReleaseAuth(config ReleaseAuthConfig) error {
	mode, err := ParseMode(string(config.Mode))
	if err != nil {
		return fmt.Errorf("da/server: release auth: %w", err)
	}
	if mode != ModeOff && config.Verifier == nil {
		return fmt.Errorf("da/server: release auth %s needs a verifier", mode)
	}
	return nil
}

func newReleaseAuthMetrics(registerer prometheus.Registerer) (*prometheus.CounterVec, *prometheus.CounterVec, error) {
	results := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "da_store_release_auth_total",
		Help: "ReleasePins authority_jws checks in dry_run and enforce by result (ok, missing, malformed, wrong_purpose, digest_mismatch, not_allowed, stale, unavailable, seq_missing, seq_stale, identical_retry); only enforce refuses.",
	}, []string{"result"})
	writes := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "da_store_release_watermark_writes_total",
		Help: "Conditional pin-record writes made by authorised releases (release: active to released; watermark: already released, watermark advanced; tombstone: absent key recorded).",
	}, []string{"result"})
	if registerer != nil {
		for _, collector := range []prometheus.Collector{results, writes} {
			if err := registerer.Register(collector); err != nil {
				return nil, nil, fmt.Errorf("da/server: register release auth metrics: %w", err)
			}
		}
	}
	return results, writes, nil
}

// releaseDecision is the verdict on a release token before the store call.
type releaseDecision struct {
	// guard, when set, makes the release a guarded one.
	guard *core.ReleaseGuard
	// verdict is the audit-log suffix.
	verdict string
	// refuse, when non-empty, refuses the release with this message.
	refuse string
	signer string
}

// authorizeRelease verifies token for key. Off and failed dry_run checks
// fall back to an unguarded release.
func (s *Server) authorizeRelease(token string, key core.PinKey) releaseDecision {
	mode := s.releaseAuth.Mode
	if mode != ModeDryRun && mode != ModeEnforce {
		return releaseDecision{}
	}
	enforce := mode == ModeEnforce
	verified, err := s.releaseAuth.Verifier.Verify(token, releaseauth.KeyBody{
		HolderID: key.HolderID, Purpose: int32(key.Purpose), ScopeKey: key.ScopeKey,
	})
	if err != nil {
		result := releaseauth.ResultMalformed
		var verr *releaseauth.Error
		if errors.As(err, &verr) {
			result = verr.Result
		}
		s.releaseResults.WithLabelValues(result).Inc()
		decision := releaseDecision{verdict: fmt.Sprintf(" release_auth=%s detail=%q", result, err.Error())}
		if enforce {
			decision.refuse = err.Error()
		}
		return decision
	}
	if verified.ReleaseSeq == nil || *verified.ReleaseSeq == 0 {
		s.releaseResults.WithLabelValues(releaseauth.ResultSeqMissing).Inc()
		decision := releaseDecision{verdict: fmt.Sprintf(" release_auth=%s signer=%s", releaseauth.ResultSeqMissing, verified.Signer)}
		if enforce {
			decision.refuse = "release token has no positive release_seq"
		}
		return decision
	}
	return releaseDecision{
		guard:   &core.ReleaseGuard{Seq: *verified.ReleaseSeq, TokenHash: releaseauth.TokenHash(token), Enforce: enforce},
		verdict: fmt.Sprintf(" signer=%s release_seq=%d", verified.Signer, *verified.ReleaseSeq),
		signer:  verified.Signer,
	}
}

// recordGuardedRelease counts a guarded release and returns its audit-log
// suffix and, when enforced and stale, the refusal message.
func (s *Server) recordGuardedRelease(decision releaseDecision, result core.ReleaseGuardResult) (string, string) {
	if result.Write != core.ReleaseWriteNone {
		s.releaseWrites.WithLabelValues(string(result.Write)).Inc()
	}
	label := releaseauth.ResultOK
	refuse := ""
	switch result.Outcome {
	case core.ReleaseIdenticalRetry:
		label = releaseauth.ResultIdenticalRetry
	case core.ReleaseStale:
		label = releaseauth.ResultSeqStale
		if decision.guard.Enforce {
			refuse = "release_seq is at or below this key's release watermark"
		}
	}
	s.releaseResults.WithLabelValues(label).Inc()
	verdict := " release_auth=" + label + decision.verdict
	if result.Write != core.ReleaseWriteNone {
		verdict += " watermark_write=" + string(result.Write)
	}
	return verdict, refuse
}
