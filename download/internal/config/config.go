// Package config loads the YAML configuration of the download service and validates it
// strictly, so that a mistake stops the service at start instead of surfacing while it runs.
package config

import (
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"
)

// ErrInvalidConfig is wrapped by every error Load returns.
var ErrInvalidConfig = errors.New("invalid configuration")

// Config is the validated configuration. Sizes are normalised to bytes, so that no consumer repeats
// a unit conversion.
//
// LogLevel is the lowest level the JSON log of run and capture writes. It is read once at start and
// does not change while the process runs.
type Config struct {
	DataDir  string
	StateDir string
	LogLevel slog.Level
	Limits   Limits
	Disk     Disk
	Capture  Capture
	Clusters []Cluster
}

// Capture holds the settings of the incident capture. The capture is off while ArchiveDir is
// empty. MaxAge is how long a capture is kept, and MaxBytes bounds the size of one capture.
type Capture struct {
	ArchiveDir string
	MaxAge     time.Duration
	MaxBytes   int64
}

// Limits holds the limits shared by all clusters.
type Limits struct {
	MaxBulkTotal         int
	MaxUnpackedFileBytes int64
}

// Disk holds the free-space thresholds in bytes. EmergencyEvict allows deleting unread files when
// the disk reaches the pause threshold.
type Disk struct {
	WarnBelowBytes  uint64
	PauseBelowBytes uint64
	EmergencyEvict  bool
}

// Cluster is the configuration of one CUCM cluster. BufferMaxAge is the maximum age of an unread
// file in logs/. LiveMaxAge is the time without change after which a live file is removed.
// Credentials are set only for clusters with Enabled true. RootCAs is set only
// for such a cluster that holds a ca_file. InsecureSkipVerify switches TLS verification off for test
// systems. The keys of NodeOverrides are node names in lower case.
type Cluster struct {
	Name               string
	Enabled            bool
	Publisher          string
	SOAPPort           int
	InsecureSkipVerify bool
	DNSSuffix          string
	NodeOverrides      map[string]string
	BufferMaxAge       time.Duration
	LiveMaxAge         time.Duration
	MaxLookback        time.Duration
	ReconcileInterval  time.Duration
	SDLDeadline        time.Duration
	Limits             ClusterLimits
	Services           []Service
	Credentials        Credentials
	RootCAs            *x509.CertPool
}

// ClusterLimits holds the download limits of one cluster.
type ClusterLimits struct {
	MaxBulkPerNode    int
	MaxBulkPerCluster int
}

// Service selects the log files of one CUCM service.
type Service struct {
	Name         string        `yaml:"name"`
	ListInterval time.Duration `yaml:"list_interval"`
	Priority     int           `yaml:"priority"`
	Exclude      []string      `yaml:"exclude"`
	LiveInclude  []string      `yaml:"live_include"`
}

// Load reads and validates the configuration file.
//
// path is the location of the YAML file. Secret and CA files are read only for clusters with
// enabled: true.
//
// It returns the validated configuration. Every error wraps ErrInvalidConfig, names the field
// path of each problem found, and never repeats a value from the file.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	file, err := decode(data)
	if err != nil {
		return Config{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	file.applyDefaults()
	if problems := file.validate(); len(problems) > 0 {
		return Config{}, invalid(problems)
	}
	cfg := file.toConfig()
	if problems := loadSecrets(file.Clusters, cfg.Clusters); len(problems) > 0 {
		return Config{}, invalid(problems)
	}
	return cfg, nil
}

func invalid(problems []string) error {
	return fmt.Errorf("%w: %s", ErrInvalidConfig, strings.Join(problems, "; "))
}
