package main

import (
	"fmt"
	"io"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/capture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// runCapture runs one incident capture as a process of its own: it reads the state database
// and the buffer, never writes to either, and writes only below archive_dir. It exits with
// exitConfig if the capture is off.
func runCapture(opts options, stdout, stderr io.Writer) int {
	if err := setServiceUmask(); err != nil {
		return fail(stderr, err)
	}
	cfg, err := config.Load(opts.configPath)
	if err != nil {
		return fail(stderr, err)
	}
	if cfg.Capture.ArchiveDir == "" {
		fmt.Fprintln(stderr, "capture: archive_dir is not set, the incident capture is off")
		return exitConfig
	}
	cluster, client, err := newClusterClient(cfg, opts, commandNameCapture)
	if err != nil {
		return fail(stderr, err)
	}
	store, err := state.OpenReadOnly(databasePath(cfg))
	if err != nil {
		return fail(stderr, err)
	}
	defer closeStore(store, stderr)
	buffer, err := spool.OpenExisting(cfg.DataDir)
	if err != nil {
		return fail(stderr, err)
	}
	ctx, stop := signalContext()
	defer stop()
	deps := capture.Deps{
		Store:           store,
		Remote:          client,
		Buffer:          buffer,
		ArchiveDir:      cfg.Capture.ArchiveDir,
		MaxBytes:        cfg.Capture.MaxBytes,
		MaxContentBytes: cfg.Limits.MaxUnpackedFileBytes,
		Now:             time.Now,
		Log:             newLogger(stdout, cfg.LogLevel),
	}
	request := capture.Request{Cluster: cluster.Name, Node: opts.node, From: opts.from, To: opts.to}
	if _, err := capture.Run(ctx, deps, request); err != nil {
		return fail(stderr, err)
	}
	return exitOK
}
