package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/gc"
	"github.com/sentioxyz/da-store/da/objects"
)

const (
	objectRecordsOff = "off"
	objectRecordsOn  = "on"
)

// gcWiring is the object-record recorder for the put path and the sweeper's
// run loop; each is nil when its feature is off.
type gcWiring struct {
	recorder *objects.Recorder
	run      func(context.Context)
}

// buildGC builds the object-record recorder (--object-records=on) and the GC
// sweeper (--gc other than off) over the control store. The recorder's grace
// is --gc-grace even with --gc=off, so ownership transfers keep the same
// timing once GC turns on.
func buildGC(cfg config, control core.PinStore, registry *prometheus.Registry, logger *log.Logger) (gcWiring, error) {
	var wiring gcWiring
	mode, err := gc.ParseMode(cfg.GC)
	if err != nil {
		return wiring, err
	}
	if cfg.ObjectRecords != objectRecordsOn {
		return wiring, nil
	}
	store, ok := control.(core.GCStore)
	if !ok {
		return wiring, fmt.Errorf("--object-records needs a control store with object records; %T has none", control)
	}
	wiring.recorder, err = objects.NewRecorder(store, cfg.Limits.IngestLeaseMS, cfg.GCGrace, registry)
	if err != nil {
		return gcWiring{}, err
	}
	if mode == gc.ModeOff {
		logger.Printf("object records on; gc off (records accumulate, nothing is collected)")
		return wiring, nil
	}
	holder, err := os.Hostname()
	if err != nil || holder == "" {
		return gcWiring{}, fmt.Errorf("gc: derive the sweeper lease holder from the hostname: %w", err)
	}
	sweeper, err := gc.New(gc.Config{
		Store:        store,
		Mode:         mode,
		Holder:       holder,
		LeaseMS:      cfg.Limits.IngestLeaseMS,
		Grace:        cfg.GCGrace,
		Interval:     cfg.GCInterval,
		SweeperLease: cfg.GCSweeperLease,
		Registerer:   registry,
	})
	if err != nil {
		return gcWiring{}, err
	}
	wiring.run = func(ctx context.Context) {
		sweeper.Run(ctx, func(err error) {
			logger.Printf("gc sweep: %v (retrying at the next interval)", err)
		})
	}
	logger.Printf("object records on; gc %s every %s (grace %s)", mode, cfg.GCInterval, cfg.GCGrace)
	return wiring, nil
}
