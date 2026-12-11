package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/arbiterallowlist"
	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/gc"
	"github.com/sentioxyz/da-store/da/quota"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"github.com/sentioxyz/da-store/da/usage"
	"github.com/sentioxyz/da-store/da/writeauth"
)

// writePolicy is the put admission configuration plus the allowlist
// watcher (of the file or of the arbiter) and the stored-bytes ledger's
// flush loop, which run until the context they are given ends. flush is the
// ledger's last flush on shutdown; runLedger and flush are nil when the
// stored-bytes quota is off.
type writePolicy struct {
	auth       storegrpc.WriteAuthConfig
	quota      storegrpc.WriteQuotaConfig
	stored     storegrpc.StoredBytesQuotaConfig
	quarantine storegrpc.WriteQuarantineConfig
	watch      func(context.Context)
	runLedger  func(context.Context)
	flush      func(context.Context) error
}

func buildWritePolicy(cfg config, usageStore core.UsageStore, registry *prometheus.Registry, logger *log.Logger) (writePolicy, error) {
	authMode, err := storegrpc.ParseMode(cfg.WriteAuth)
	if err != nil {
		return writePolicy{}, err
	}
	quotaMode, err := storegrpc.ParseMode(cfg.WriteQuota)
	if err != nil {
		return writePolicy{}, err
	}
	storedMode, err := storegrpc.ParseMode(cfg.WriteStoredBytesQuota)
	if err != nil {
		return writePolicy{}, err
	}
	quarantineMode, err := storegrpc.ParseMode(cfg.WriteQuarantine)
	if err != nil {
		return writePolicy{}, err
	}
	policy := writePolicy{
		auth:       storegrpc.WriteAuthConfig{Mode: authMode},
		quota:      storegrpc.WriteQuotaConfig{Mode: quotaMode},
		stored:     storegrpc.StoredBytesQuotaConfig{Mode: storedMode},
		quarantine: storegrpc.WriteQuarantineConfig{Mode: quarantineMode},
	}
	if authMode == storegrpc.ModeOff {
		return policy, nil
	}
	writers := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_write_allowlist_writers",
		Help: "Writers in the loaded put allowlist.",
	})
	if err := registry.Register(writers); err != nil {
		return writePolicy{}, fmt.Errorf("register allowlist metrics: %w", err)
	}
	if quarantineMode != storegrpc.ModeOff {
		policy.quarantine.Set = writeauth.NewQuarantine()
	}
	if strings.TrimSpace(cfg.WriteAllowlistArbiter) != "" {
		policy.auth.Verifier, policy.watch, err = arbiterAllowlist(cfg, policy.quarantine.Set, registry, writers, logger)
	} else if quarantineMode != storegrpc.ModeOff {
		return writePolicy{}, fmt.Errorf("--write-quarantine needs --write-allowlist-arbiter")
	} else {
		policy.auth.Verifier, policy.watch, err = fileAllowlist(cfg, registry, writers, logger)
	}
	if err != nil {
		return writePolicy{}, err
	}
	if quotaMode != storegrpc.ModeOff {
		limiter, err := quota.New(cfg.quotaConfig())
		if err != nil {
			return writePolicy{}, err
		}
		policy.quota.Limiter = limiter
		logger.Printf("write quota %s: %.0f puts/s (burst %d), %.0f new bytes/s (burst %d) per writer",
			quotaMode, cfg.WriteQuotaPutsPerSec, cfg.WriteQuotaPutsBurst, cfg.WriteQuotaBytesPerSec, cfg.WriteQuotaBytesBurst)
	}
	if storedMode != storegrpc.ModeOff {
		if usageStore == nil {
			return writePolicy{}, fmt.Errorf("stored-bytes quota needs a control store")
		}
		ledger, err := usage.New(usageStore, registry)
		if err != nil {
			return writePolicy{}, err
		}
		policy.stored.Limit = cfg.WriteStoredBytesLimit
		policy.stored.Ledger = ledger
		policy.runLedger = func(ctx context.Context) {
			ledger.Run(ctx, cfg.WriteStoredBytesFlush, func(err error) {
				logger.Printf("stored-bytes ledger: %v (the delta is kept for the next flush)", err)
			})
		}
		policy.flush = ledger.Flush
		scope := " (lifetime cap unless --gc=on reclaims collectable objects)"
		if cfg.GC == string(gc.ModeOn) {
			scope = ""
		}
		logger.Printf("stored-bytes quota %s: %d bytes per writer%s, ledger flushed every %s",
			storedMode, cfg.WriteStoredBytesLimit, scope, cfg.WriteStoredBytesFlush)
	}
	return policy, nil
}

// fileAllowlist loads --write-allowlist-file and re-reads it every
// --write-allowlist-reload.
func fileAllowlist(cfg config, registry *prometheus.Registry, writers prometheus.Gauge, logger *log.Logger) (*writeauth.Verifier, func(context.Context), error) {
	list, data, err := writeauth.LoadAllowlistFile(cfg.WriteAllowlistFile)
	if err != nil {
		return nil, nil, err
	}
	if network := strings.TrimSpace(cfg.WriteNetworkID); network != "" && network != list.NetworkID {
		return nil, nil, fmt.Errorf("--write-network-id %q does not match the allowlist file's network_id %q", network, list.NetworkID)
	}
	verifier, err := writeauth.NewVerifier(list, cfg.WriteAuthMaxSkew)
	if err != nil {
		return nil, nil, err
	}
	reloadErrors := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "da_store_write_allowlist_reload_errors_total",
		Help: "Allowlist re-reads that failed and kept the previous allowlist.",
	})
	if err := registry.Register(reloadErrors); err != nil {
		return nil, nil, fmt.Errorf("register allowlist metrics: %w", err)
	}
	writers.Set(float64(len(list.Writers)))
	logger.Printf("write auth %s: %d writer(s) for network %q from %s", cfg.WriteAuth, len(list.Writers), list.NetworkID, cfg.WriteAllowlistFile)
	watch := func(ctx context.Context) {
		verifier.WatchFile(ctx, cfg.WriteAllowlistFile, data, cfg.WriteAllowlistReload,
			func(list *writeauth.Allowlist) {
				writers.Set(float64(len(list.Writers)))
				logger.Printf("write allowlist reloaded: %d writer(s)", len(list.Writers))
			},
			func(err error) {
				reloadErrors.Inc()
				logger.Printf("write allowlist: %v (keeping the previous allowlist)", err)
			})
	}
	return verifier, watch, nil
}

// arbiterAllowlist follows the arbiter's TableRegistry si_indexers. The store
// starts without an allowlist and serves reads at once: in enforce mode puts
// are UNAVAILABLE (retryable) until the first snapshot arrives, so a cold
// start never waits on the arbiter. Afterwards an unreachable arbiter keeps
// the last allowlist.
func arbiterAllowlist(cfg config, quarantine *writeauth.Quarantine, registry *prometheus.Registry, writers prometheus.Gauge, logger *log.Logger) (*writeauth.Verifier, func(context.Context), error) {
	addrs, err := splitAddrs(cfg.WriteAllowlistArbiter)
	if err != nil {
		return nil, nil, err
	}
	verifier, err := writeauth.NewPendingVerifier(strings.TrimSpace(cfg.WriteNetworkID), cfg.WriteAuthMaxSkew)
	if err != nil {
		return nil, nil, err
	}
	version := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_write_allowlist_registry_version",
		Help: "Latest arbiter TableRegistry version seen by the allowlist follower.",
	})
	lastMessage := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_write_allowlist_registry_last_message_timestamp_seconds",
		Help: "Unix time of the latest TableRegistry message; the arbiter sends one at least every heartbeat, so time() minus this is the allowlist's age.",
	})
	connected := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_write_allowlist_registry_connected",
		Help: "1 while a TableRegistry watch stream is delivering.",
	})
	ready := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_write_allowlist_ready",
		Help: "1 once an allowlist is loaded; until then enforce-mode puts are UNAVAILABLE.",
	})
	syncErrors := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "da_store_write_allowlist_registry_errors_total",
		Help: "TableRegistry calls that failed and snapshots that were refused; the current allowlist is kept.",
	}, []string{"kind"})
	quarantined := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "da_store_write_quarantined_indexers",
		Help: "Indexers in the arbiter's quarantined_indexers, as last installed (only with --write-quarantine).",
	})
	collectors := []prometheus.Collector{version, lastMessage, connected, ready, syncErrors}
	if quarantine != nil {
		collectors = append(collectors, quarantined)
	}
	for _, collector := range collectors {
		if err := registry.Register(collector); err != nil {
			return nil, nil, fmt.Errorf("register allowlist metrics: %w", err)
		}
	}
	creds, err := cfg.arbiterCredentials(cfg.WriteNetworkID, logger)
	if err != nil {
		return nil, nil, err
	}
	follower, err := arbiterallowlist.New(arbiterallowlist.Config{
		TransportCredentials: creds,
		Addrs:                addrs,
		NetworkID:            strings.TrimSpace(cfg.WriteNetworkID),
		MaxRecvMsgSize:       cfg.WriteAllowlistArbiterMaxRecv,
		Quarantine:           quarantine,
		Logger:               logger,
	}, verifier, arbiterallowlist.Events{
		QuarantineInstalled: func(_ uint64, ids []uint64) { quarantined.Set(float64(len(ids))) },
		Installed: func(_ uint64, list *writeauth.Allowlist) {
			writers.Set(float64(len(list.Writers)))
			ready.Set(1)
		},
		Message: func(v uint64) {
			version.Set(float64(v))
			lastMessage.Set(float64(time.Now().UnixNano()) / 1e9)
		},
		Connected: func(value bool) {
			if value {
				connected.Set(1)
			} else {
				connected.Set(0)
			}
		},
		Error: func(kind string, _ error) { syncErrors.WithLabelValues(kind).Inc() },
	})
	if err != nil {
		return nil, nil, err
	}
	logger.Printf("write auth %s: allowlist for network %q follows the arbiter TableRegistry at %s", cfg.WriteAuth, cfg.WriteNetworkID, strings.Join(addrs, ","))
	if quarantine != nil {
		logger.Printf("write quarantine %s: puts by indexers in the registry's quarantined_indexers are checked", cfg.WriteQuarantine)
	}
	return verifier, follower.Run, nil
}

// splitAddrs parses a comma-separated address list, ignoring blanks.
func splitAddrs(raw string) ([]string, error) {
	var addrs []string
	for _, addr := range strings.Split(raw, ",") {
		if addr = strings.TrimSpace(addr); addr != "" {
			addrs = append(addrs, addr)
		}
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("no address in %q", raw)
	}
	return addrs, nil
}

// logArchivePutAuth says how Arbiter history-archive puts (da-archive-put-v1)
// are authenticated: against the ReleasePins authority list,
// so without one (--enforcement=off) write auth enforce refuses them.
func logArchivePutAuth(logger *log.Logger, writeAuth, releaseAuth storegrpc.Mode) {
	if writeAuth == storegrpc.ModeOff || writeAuth == "" {
		return
	}
	if releaseAuth == storegrpc.ModeOff || releaseAuth == "" {
		if writeAuth == storegrpc.ModeEnforce {
			logger.Printf("write auth enforce: Arbiter archive puts (da-archive-put-v1) are refused: they need a release authority list (--enforcement=dry_run|on)")
		} else {
			logger.Printf("write auth dry_run: Arbiter archive puts (da-archive-put-v1) cannot be verified without a release authority list (--enforcement=dry_run|on); counted and admitted as anonymous")
		}
		return
	}
	logger.Printf("write auth %s: Arbiter archive puts (da-archive-put-v1) are verified against the release authority list", writeAuth)
}
