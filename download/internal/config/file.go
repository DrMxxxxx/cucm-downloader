package config

import (
	"strings"
	"time"
)

const (
	defaultMaxBulkTotal      = 32
	defaultMaxUnpackedFileMB = 1024
	defaultWarnBelowFreeGB   = 50
	defaultPauseBelowFreeGB  = 20
	defaultSOAPPort          = 8443
	defaultBufferMaxAge      = 30 * time.Minute
	defaultLiveMaxAge        = 24 * time.Hour
	defaultMaxLookback       = 168 * time.Hour
	defaultReconcileInterval = 15 * time.Minute
	defaultSDLDeadline       = 10 * time.Minute
	defaultMaxBulkPerNode    = 4
	defaultMaxBulkPerCluster = 20
	defaultCaptureMaxAge     = 168 * time.Hour
	defaultCaptureMaxGB      = 10
	defaultLogLevel          = "info"

	bytesPerMB = 1_000_000
	bytesPerGB = 1_000_000_000
)

// The file model mirrors the YAML keys. Keys with a default are pointers: an explicit 0 must fail
// validation and must not turn into the default.
type fileConfig struct {
	DataDir  string        `yaml:"data_dir"`
	StateDir string        `yaml:"state_dir"`
	LogLevel *string       `yaml:"log_level"`
	Limits   fileLimits    `yaml:"limits"`
	Disk     fileDisk      `yaml:"disk"`
	Clusters []fileCluster `yaml:"clusters"`

	ArchiveDir    string         `yaml:"archive_dir"`
	CaptureMaxAge *time.Duration `yaml:"capture_max_age"`
	CaptureMaxGB  *int           `yaml:"capture_max_gb"`
}

type fileLimits struct {
	MaxBulkTotal      *int `yaml:"max_bulk_total"`
	MaxUnpackedFileMB *int `yaml:"max_unpacked_file_mb"`
}

type fileDisk struct {
	WarnBelowFreeGB  *int `yaml:"warn_below_free_gb"`
	PauseBelowFreeGB *int `yaml:"pause_below_free_gb"`
	EmergencyEvict   bool `yaml:"emergency_evict"`
}

type fileCluster struct {
	Name               string            `yaml:"name"`
	Enabled            bool              `yaml:"enabled"`
	Publisher          string            `yaml:"publisher"`
	SOAPPort           *int              `yaml:"soap_port"`
	CAFile             string            `yaml:"ca_file"`
	InsecureSkipVerify bool              `yaml:"insecure_skip_verify"`
	UsernameFile       string            `yaml:"username_file"`
	PasswordFile       string            `yaml:"password_file"`
	DNSSuffix          string            `yaml:"dns_suffix"`
	NodeOverrides      map[string]string `yaml:"node_overrides"`
	BufferMaxAge       *time.Duration    `yaml:"buffer_max_age"`
	LiveMaxAge         *time.Duration    `yaml:"live_max_age"`
	MaxLookback        *time.Duration    `yaml:"max_lookback"`
	ReconcileInterval  *time.Duration    `yaml:"reconcile_interval"`
	SDLDeadline        *time.Duration    `yaml:"sdl_deadline"`
	Limits             fileClusterLimits `yaml:"limits"`
	Services           []Service         `yaml:"services"`
}

type fileClusterLimits struct {
	MaxBulkPerNode    *int `yaml:"max_bulk_per_node"`
	MaxBulkPerCluster *int `yaml:"max_bulk_per_cluster"`
}

func setDefault[T any](field **T, value T) {
	if *field == nil {
		*field = &value
	}
}

func (f *fileConfig) applyDefaults() {
	setDefault(&f.LogLevel, defaultLogLevel)
	setDefault(&f.Limits.MaxBulkTotal, defaultMaxBulkTotal)
	setDefault(&f.Limits.MaxUnpackedFileMB, defaultMaxUnpackedFileMB)
	setDefault(&f.Disk.WarnBelowFreeGB, defaultWarnBelowFreeGB)
	setDefault(&f.Disk.PauseBelowFreeGB, defaultPauseBelowFreeGB)
	setDefault(&f.CaptureMaxAge, defaultCaptureMaxAge)
	setDefault(&f.CaptureMaxGB, defaultCaptureMaxGB)
	for index := range f.Clusters {
		f.Clusters[index].applyDefaults()
	}
}

func (c *fileCluster) applyDefaults() {
	setDefault(&c.SOAPPort, defaultSOAPPort)
	setDefault(&c.BufferMaxAge, defaultBufferMaxAge)
	setDefault(&c.LiveMaxAge, defaultLiveMaxAge)
	setDefault(&c.MaxLookback, defaultMaxLookback)
	setDefault(&c.ReconcileInterval, defaultReconcileInterval)
	setDefault(&c.SDLDeadline, defaultSDLDeadline)
	setDefault(&c.Limits.MaxBulkPerNode, defaultMaxBulkPerNode)
	setDefault(&c.Limits.MaxBulkPerCluster, defaultMaxBulkPerCluster)
}

// toConfig must run after applyDefaults and a clean validate, which guarantee that every pointer
// is set and that the unit conversions cannot overflow.
func (f *fileConfig) toConfig() Config {
	clusters := make([]Cluster, len(f.Clusters))
	for index := range f.Clusters {
		clusters[index] = f.Clusters[index].toCluster()
	}
	return Config{
		DataDir:  f.DataDir,
		StateDir: f.StateDir,
		LogLevel: logLevels[*f.LogLevel],
		Limits: Limits{
			MaxBulkTotal:         *f.Limits.MaxBulkTotal,
			MaxUnpackedFileBytes: int64(*f.Limits.MaxUnpackedFileMB) * bytesPerMB,
		},
		Disk: Disk{
			WarnBelowBytes:  uint64(*f.Disk.WarnBelowFreeGB) * bytesPerGB,
			PauseBelowBytes: uint64(*f.Disk.PauseBelowFreeGB) * bytesPerGB,
			EmergencyEvict:  f.Disk.EmergencyEvict,
		},
		Capture: Capture{
			ArchiveDir: f.ArchiveDir,
			MaxAge:     *f.CaptureMaxAge,
			MaxBytes:   int64(*f.CaptureMaxGB) * bytesPerGB,
		},
		Clusters: clusters,
	}
}

// lowerKeys returns a copy of the overrides with lower-case node names, because node names are
// compared without regard to case. validate has already refused keys that collide in lower case.
func lowerKeys(overrides map[string]string) map[string]string {
	if overrides == nil {
		return nil
	}
	lowered := make(map[string]string, len(overrides))
	for node, address := range overrides {
		lowered[strings.ToLower(node)] = address
	}
	return lowered
}

func (c *fileCluster) toCluster() Cluster {
	return Cluster{
		Name:               c.Name,
		Enabled:            c.Enabled,
		Publisher:          c.Publisher,
		SOAPPort:           *c.SOAPPort,
		InsecureSkipVerify: c.InsecureSkipVerify,
		DNSSuffix:          c.DNSSuffix,
		NodeOverrides:      lowerKeys(c.NodeOverrides),
		BufferMaxAge:       *c.BufferMaxAge,
		LiveMaxAge:         *c.LiveMaxAge,
		MaxLookback:        *c.MaxLookback,
		ReconcileInterval:  *c.ReconcileInterval,
		SDLDeadline:        *c.SDLDeadline,
		Limits: ClusterLimits{
			MaxBulkPerNode:    *c.Limits.MaxBulkPerNode,
			MaxBulkPerCluster: *c.Limits.MaxBulkPerCluster,
		},
		Services: c.Services,
	}
}
