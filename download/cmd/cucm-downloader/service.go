package main

import (
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/capture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/diskguard"
	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/retention"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

func runService(opts options, stdout, stderr io.Writer) int {
	if err := setServiceUmask(); err != nil {
		return fail(stderr, err)
	}
	cfg, err := config.Load(opts.configPath)
	if err != nil {
		return fail(stderr, err)
	}
	unlock, err := lockStateDir(cfg.StateDir)
	if err != nil {
		return fail(stderr, err)
	}
	defer func() {
		if err := unlock(); err != nil {
			fmt.Fprintln(stderr, err)
		}
	}()
	files, err := spool.New(cfg.DataDir)
	if err != nil {
		return fail(stderr, err)
	}
	if err := files.CleanTemp(); err != nil {
		return fail(stderr, err)
	}
	store, err := state.Open(databasePath(cfg))
	if err != nil {
		return fail(stderr, err)
	}
	defer closeStore(store, stderr)

	ctx, stop := signalContext()
	defer stop()
	log := newLogger(stdout, cfg.LogLevel)
	log.Info("service starting", "clusters", len(cfg.Clusters))
	guard := diskguard.New(files.FreeBytes, diskThresholds(cfg), store, log)
	deps := maintenanceDeps(cfg, files, store, guard, log)
	if deps.Sync, err = syncDeps(cfg, files, store); err != nil {
		return fail(stderr, err)
	}
	mirror := newMirror(cfg, files, store, log)
	deps.Live = mirror
	deps.Sync.Live = mirror
	if cfg.Capture.ArchiveDir != "" {
		deps.Captures = capture.NewCleaner(cfg.Capture.ArchiveDir, cfg.Capture.MaxAge, log)
	}
	if err := supervisor.Run(ctx, deps); err != nil {
		return fail(stderr, err)
	}
	log.Info("service stopped")
	return exitOK
}

func diskThresholds(cfg config.Config) diskguard.Thresholds {
	return diskguard.Thresholds{
		WarnBelow:  cfg.Disk.WarnBelowBytes,
		PauseBelow: cfg.Disk.PauseBelowBytes,
	}
}

// newMirror returns the live mirror. It is created always: without live_include no live entry
// is made, and its sweep still removes the generations that exist after live_max_age.
func newMirror(cfg config.Config, files *spool.Spool, store *state.Store, log *slog.Logger) *live.Mirror {
	return live.NewMirror(live.MirrorDeps{
		Store:           store,
		Files:           files,
		MaxContentBytes: cfg.Limits.MaxUnpackedFileBytes,
		MaxAges:         cfg.LiveMaxAges(),
		Log:             log,
	})
}

func maintenanceDeps(cfg config.Config, files *spool.Spool, store *state.Store, guard *diskguard.Guard, log *slog.Logger) supervisor.Deps {
	return supervisor.Deps{
		Store:   store,
		Guard:   guard,
		Sweeper: retention.NewSweeper(store, files, cfg.BufferMaxAges(), log),

		EmergencyEvict: cfg.Disk.EmergencyEvict,
		PauseBelow:     cfg.Disk.PauseBelowBytes,

		Now: time.Now,
		Log: log,
	}
}

// syncDeps wires the download side for every enabled cluster. A disabled cluster has no credentials
// and is skipped. It fails if a client cannot be built.
func syncDeps(cfg config.Config, files *spool.Spool, store *state.Store) (*supervisor.SyncDeps, error) {
	deps := &supervisor.SyncDeps{
		Store:           store,
		Files:           files,
		MaxBulkTotal:    cfg.Limits.MaxBulkTotal,
		MaxContentBytes: cfg.Limits.MaxUnpackedFileBytes,
	}
	for _, cluster := range cfg.Clusters {
		if !cluster.Enabled {
			continue
		}
		client, err := cucm.NewClient(cluster, cluster.Credentials, cucm.DefaultLimits())
		if err != nil {
			return nil, fmt.Errorf("cluster %s: %w", cluster.Name, err)
		}
		deps.Clusters = append(deps.Clusters, supervisor.ClusterDeps{Config: cluster, Remote: client})
	}
	return deps, nil
}
