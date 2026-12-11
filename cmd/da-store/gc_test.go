package main

import (
	"io"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func parseForGC(t *testing.T, args []string, env map[string]string) (config, error) {
	t.Helper()
	return parseConfig(args, func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	}, os.Stderr)
}

func validGCConfig() config {
	cfg := defaultConfig()
	cfg.Dev = true
	cfg.WriteAuth, cfg.WriteAllowlistFile, cfg.WriteStoredBytesQuota = "enforce", "/x", "enforce"
	cfg.ObjectRecords = "on"
	cfg.GC = "on"
	return cfg
}

func TestConfigGCDefaultsOff(t *testing.T) {
	cfg := defaultConfig()
	if cfg.ObjectRecords != "off" || cfg.GC != "off" || cfg.GCInterval != time.Hour || cfg.GCGrace != time.Hour || cfg.GCSweeperLease != 15*time.Minute {
		t.Fatalf("defaults = %q %q %s %s %s", cfg.ObjectRecords, cfg.GC, cfg.GCInterval, cfg.GCGrace, cfg.GCSweeperLease)
	}
	cfg.Dev = true
	if err := cfg.validate(); err != nil {
		t.Fatalf("defaults refused: %v", err)
	}
}

func TestConfigGCNeedsObjectRecords(t *testing.T) {
	for _, mode := range []string{"dry_run", "on"} {
		cfg := validGCConfig()
		cfg.GC, cfg.ObjectRecords = mode, "off"
		err := cfg.validate()
		if err == nil || !strings.Contains(err.Error(), "--object-records") {
			t.Errorf("gc=%s without object records: %v", mode, err)
		}
	}
}

func TestConfigGCNeedsStoredBytesLedger(t *testing.T) {
	cfg := validGCConfig()
	cfg.WriteStoredBytesQuota = "off"
	err := cfg.validate()
	if err == nil || !strings.Contains(err.Error(), "--write-stored-bytes-quota") {
		t.Fatalf("gc without ledger: %v", err)
	}
	if err := validGCConfig().validate(); err != nil {
		t.Fatalf("valid gc config refused: %v", err)
	}
	cfg = validGCConfig()
	cfg.GC = "off"
	cfg.WriteStoredBytesQuota = "off"
	if err := cfg.validate(); err != nil {
		t.Fatalf("object records alone refused: %v", err)
	}
}

func TestConfigGCRejectsBadValues(t *testing.T) {
	for name, mutate := range map[string]func(*config){
		"bad gc mode":        func(c *config) { c.GC = "yes" },
		"bad records mode":   func(c *config) { c.ObjectRecords = "dry_run" },
		"zero interval":      func(c *config) { c.GCInterval = 0 },
		"zero sweeper lease": func(c *config) { c.GCSweeperLease = 0 },
		"negative grace":     func(c *config) { c.GCGrace = -time.Second },
	} {
		cfg := validGCConfig()
		mutate(&cfg)
		if err := cfg.validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestConfigGCEnvOverrides(t *testing.T) {
	cfg, err := parseForGC(t, []string{"--gc-grace=2h"}, map[string]string{
		"DA_STORE_OBJECT_RECORDS":   "on",
		"DA_STORE_GC":               "dry_run",
		"DA_STORE_GC_INTERVAL":      "30m",
		"DA_STORE_GC_GRACE":         "10m",
		"DA_STORE_GC_SWEEPER_LEASE": "20m",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ObjectRecords != "on" || cfg.GC != "dry_run" || cfg.GCInterval != 30*time.Minute || cfg.GCGrace != 2*time.Hour || cfg.GCSweeperLease != 20*time.Minute {
		t.Fatalf("parsed = %q %q %s %s %s", cfg.ObjectRecords, cfg.GC, cfg.GCInterval, cfg.GCGrace, cfg.GCSweeperLease)
	}
}

func TestBuildGCWiresRecorderAndSweeper(t *testing.T) {
	var out strings.Builder
	logger := log.New(&out, "", 0)
	cfg := validGCConfig()
	cfg.GC = "dry_run"
	opened, err := openBackends(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	gcWiring, err := buildGC(cfg, opened.pins, prometheus.NewRegistry(), logger)
	if err != nil {
		t.Fatal(err)
	}
	if gcWiring.recorder == nil || gcWiring.run == nil {
		t.Fatalf("wiring = %+v", gcWiring)
	}
	if !strings.Contains(out.String(), "object records on; gc dry_run every 1h0m0s (grace 1h0m0s)") {
		t.Fatalf("log = %q", out.String())
	}

	off := defaultConfig()
	off.Dev = true
	gcWiring, err = buildGC(off, opened.pins, prometheus.NewRegistry(), log.New(io.Discard, "", 0))
	if err != nil || gcWiring.recorder != nil || gcWiring.run != nil {
		t.Fatalf("off wiring = %+v, %v", gcWiring, err)
	}
}
