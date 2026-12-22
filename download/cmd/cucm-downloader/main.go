// Command cucm-downloader copies log files from CUCM clusters to local storage.
//
// It is the only package that exits the process. All work happens in run, which returns the exit
// code, so the commands can be tested without ending the test binary.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
	// exitConfig is EX_CONFIG of sysexits.h. Restarting cannot help, so it stands out from a
	// runtime failure.
	exitConfig = 78

	defaultConfigPath = "/etc/cucm-downloader/config.yaml"
	databaseName      = "state.db"
	serviceLockName   = "service.lock"

	commandNameRun    = "run"
	commandNameStatus = "status"
	commandNameHealth = "health"
	commandNameProbe  = "probe"

	commandNameCapture = "capture"

	usageText = "usage: cucm-downloader run|status|health|probe|capture [--config <path>]\n" +
		"       status also accepts --json\n" +
		"       probe also accepts --cluster <name>\n" +
		"       capture (experimental) needs --from <time> --to <time> (RFC 3339 with offset) and\n" +
		"       accepts --cluster <name> and --node <name>\n"
)

var (
	errServiceRunning      = errors.New("another service holds the lock")
	errStateDirNotWritable = errors.New("state directory not writable")
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run dispatches one command line.
//
// args are the arguments after the program name, and stdout and stderr receive all output.
//
// It returns the exit code: 0 success, 1 runtime failure, 2 usage, 78 invalid configuration or
// failed writability check.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return usageError(stderr, "a command is required")
	}
	command, arguments := args[0], args[1:]
	switch command {
	case commandNameRun, commandNameStatus, commandNameHealth, commandNameProbe, commandNameCapture:
	default:
		return usageError(stderr, fmt.Sprintf("unknown command %q", command))
	}
	opts, err := parseOptions(command, arguments)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprint(stderr, usageText)
		return exitOK
	}
	if err != nil {
		return usageError(stderr, err.Error())
	}
	switch command {
	case commandNameRun:
		return runService(opts, stdout, stderr)
	case commandNameStatus:
		return runStatus(opts, stdout, stderr)
	case commandNameProbe:
		return runProbe(opts, stdout, stderr)
	case commandNameCapture:
		return runCapture(opts, stdout, stderr)
	default:
		return runHealth(opts, stderr)
	}
}

func usageError(stderr io.Writer, message string) int {
	fmt.Fprintf(stderr, "%s\n%s", message, usageText)
	return exitUsage
}

type options struct {
	configPath string
	json       bool
	cluster    string
	node       string
	from, to   time.Time
}

func parseOptions(command string, args []string) (options, error) {
	var opts options
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	// run reports every problem itself, so that it appears exactly once.
	flags.SetOutput(io.Discard)
	flags.StringVar(&opts.configPath, "config", defaultConfigPath, "path of the configuration file")
	if command == commandNameStatus {
		flags.BoolVar(&opts.json, "json", false, "print the report as JSON")
	}
	if command == commandNameProbe {
		flags.StringVar(&opts.cluster, "cluster", "", "name of the cluster to probe")
	}
	var from, to string
	if command == commandNameCapture {
		flags.StringVar(&opts.cluster, "cluster", "", "name of the cluster to capture")
		flags.StringVar(&opts.node, "node", "", "name of the node to capture, default all nodes")
		flags.StringVar(&from, "from", "", "start of the window, RFC 3339 with offset")
		flags.StringVar(&to, "to", "", "end of the window, RFC 3339 with offset")
	}
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	if flags.NArg() > 0 {
		return options{}, fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if command == commandNameCapture {
		var err error
		if opts.from, err = parseWindowEnd("--from", from); err != nil {
			return options{}, err
		}
		if opts.to, err = parseWindowEnd("--to", to); err != nil {
			return options{}, err
		}
	}
	return opts, nil
}

// parseWindowEnd reads one end of the capture window. The offset is required, so that a window is
// never read in the time zone of the host by accident.
func parseWindowEnd(flagName, value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, fmt.Errorf("%s is required", flagName)
	}
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s must be a time in RFC 3339 format with offset, such as 2026-11-19T10:00:00+01:00", flagName)
	}
	return parsed, nil
}

// fail prints err and returns the exit code it stands for.
func fail(stderr io.Writer, err error) int {
	fmt.Fprintln(stderr, err)
	switch {
	case errors.Is(err, config.ErrInvalidConfig),
		errors.Is(err, spool.ErrNotWritable),
		errors.Is(err, state.ErrNotWritable),
		errors.Is(err, errServiceRunning),
		errors.Is(err, errStateDirNotWritable):
		return exitConfig
	default:
		return exitFailure
	}
}

// newLogger returns the JSON logger of run and capture, which writes records from level up.
func newLogger(stdout io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(stdout, &slog.HandlerOptions{Level: level}))
}

func databasePath(cfg config.Config) string {
	return filepath.Join(cfg.StateDir, databaseName)
}

func closeStore(store *state.Store, stderr io.Writer) {
	if err := store.Close(); err != nil {
		fmt.Fprintln(stderr, err)
	}
}

// signalContext returns a context that ends on SIGTERM or SIGINT. The caller must call stop.
func signalContext() (ctx context.Context, stop context.CancelFunc) {
	return signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
}

// newClusterClient picks the enabled cluster for command (see enabledCluster) and builds its client.
func newClusterClient(cfg config.Config, opts options, command string) (config.Cluster, *cucm.Client, error) {
	cluster, err := enabledCluster(cfg, opts.cluster, command)
	if err != nil {
		return config.Cluster{}, nil, err
	}
	client, err := cucm.NewClient(cluster, cluster.Credentials, cucm.DefaultLimits())
	if err != nil {
		return config.Cluster{}, nil, err
	}
	return cluster, client, nil
}
