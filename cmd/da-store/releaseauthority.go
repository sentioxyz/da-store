package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/arbiterauthority"
	"github.com/sentioxyz/da-store/da/releaseauth"
)

// followReleaseAuthority builds a pending release verifier and the follower
// that installs the Arbiter's committed operational set into it
// (--release-authority-source=follow). The store serves at once:
// until the first answer every token is "unavailable", which dry_run counts
// and on refuses (the Arbiter retries on its next custody pass), so a cold
// start never waits on the Arbiter. Afterwards an unreachable Arbiter keeps
// the last list. See da/arbiterauthority for the threat model: the answer is
// trusted, not verified.
func followReleaseAuthority(cfg config, registry *prometheus.Registry, logger *log.Logger) (*releaseauth.Verifier, func(context.Context), error) {
	addrs, err := splitAddrs(cfg.ReleaseAuthorityArbiter)
	if err != nil {
		return nil, nil, err
	}
	verifier := releaseauth.NewPendingVerifier(cfg.ReleaseAuthMaxSkew)
	ready := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_release_authority_ready",
		Help: "1 once the followed release authority list is loaded; until then release tokens are unavailable (refused under --enforcement=on).",
	})
	epoch := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_release_authority_epoch",
		Help: "Arbiter consensus epoch of the latest accepted consensus history answer.",
	})
	addresses := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_release_authority_addresses",
		Help: "Addresses in the installed release authority list.",
	})
	lastPoll := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_release_authority_last_poll_timestamp_seconds",
		Help: "Unix time of the latest accepted consensus history answer; time() minus this is the list's age.",
	})
	errorsTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "da_store_release_authority_errors_total",
		Help: "Consensus history polls that failed or were refused (rpc, unimplemented, network_mismatch, behind, malformed, empty, invalid); the current list is kept.",
	}, []string{"kind"})
	if registry != nil {
		for _, collector := range []prometheus.Collector{ready, epoch, addresses, lastPoll, errorsTotal} {
			if err := registry.Register(collector); err != nil {
				return nil, nil, fmt.Errorf("register release authority metrics: %w", err)
			}
		}
	}
	creds, err := cfg.arbiterCredentials(cfg.ReleaseAuthorityNetworkID, logger)
	if err != nil {
		return nil, nil, err
	}
	follower, err := arbiterauthority.New(arbiterauthority.Config{
		TransportCredentials: creds,
		Addrs:                addrs,
		NetworkID:            strings.TrimSpace(cfg.ReleaseAuthorityNetworkID),
		PollInterval:         cfg.ReleaseAuthorityPollInterval,
		Logger:               logger,
	}, verifier, arbiterauthority.Events{
		Installed: func(_ uint64, list []string) {
			addresses.Set(float64(len(list)))
			ready.Set(1)
		},
		Polled: func(e uint64) {
			epoch.Set(float64(e))
			lastPoll.Set(float64(time.Now().UnixNano()) / 1e9)
		},
		Error: func(kind string, _ error) { errorsTotal.WithLabelValues(kind).Inc() },
	})
	if err != nil {
		return nil, nil, err
	}
	trust := "plaintext: whoever can reach or impersonate the data plane is trusted"
	if creds != nil {
		trust = "TLS: any voter certified by the network CA is trusted"
	}
	logger.Printf("release authority list follows the arbiter's committed operational set at %s (network %q, poll %s); the answer is trusted, not verified (%s)", strings.Join(addrs, ","), cfg.ReleaseAuthorityNetworkID, cfg.ReleaseAuthorityPollInterval, trust)
	return verifier, follower.Run, nil
}
