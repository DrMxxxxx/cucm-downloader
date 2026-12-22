package config

import (
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/netip"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
)

const (
	minPort       = 1
	maxPort       = 65535
	maxHostLength = 253

	// Larger values would overflow the conversion to bytes.
	maxFreeGB         = math.MaxUint64 / bytesPerGB
	maxUnpackedFileMB = math.MaxInt64 / bytesPerMB
	maxCaptureGB      = math.MaxInt64 / bytesPerGB

	sdlPrefix = "sdl"

	// A listing every few milliseconds would hammer the cluster, and below the default
	// list_interval nearly every listing would count as a full one (see logsync/listing.go).
	minListInterval      = 10 * time.Second
	minReconcileInterval = 60 * time.Second
)

var (
	// logLevels holds the only accepted spellings. slog.Level.UnmarshalText would also take other
	// cases and offsets such as INFO+2.
	logLevels = map[string]slog.Level{
		"debug": slog.LevelDebug,
		"info":  slog.LevelInfo,
		"warn":  slog.LevelWarn,
		"error": slog.LevelError,
	}

	hostPattern = regexp.MustCompile(
		`^[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?)*$`)

	// sdlSamples are the shapes of closed SDL files. An exclude pattern matching one of them could
	// drop mandatory call data.
	sdlSamples = []string{
		"SDL001_100_000001.txt.gz",
		"SDL003_100_000002.txt.gz",
		"SDL001_200_000356.txt.gz",
		"SDL001_100_000001.txt",
	}

	// sdlActiveSample is the active shape. Excludes may match it (*.gzo), live_include may not.
	sdlActiveSample = "SDL001_100_000001.txt.gzo"
)

// checker collects problems, so that one run shows the operator all of them. Messages name the
// field but never its value, because a value may be a misplaced secret.
type checker struct {
	problems []string
}

func (c *checker) add(field, message string) {
	c.problems = append(c.problems, field+": "+message)
}

func (c *checker) atLeast(field string, value, minimum int) {
	if value < minimum {
		c.add(field, fmt.Sprintf("must be at least %d", minimum))
	}
}

func (c *checker) positive(field string, value time.Duration) {
	if value <= 0 {
		c.add(field, "must be positive")
	}
}

func (c *checker) atLeastDuration(field string, value, minimum time.Duration) {
	if value < minimum {
		c.add(field, fmt.Sprintf("must be at least %ds", int64(minimum.Seconds())))
	}
}

func (c *checker) port(field string, value int) {
	if value < minPort || value > maxPort {
		c.add(field, fmt.Sprintf("must be between %d and %d", minPort, maxPort))
	}
}

func (c *checker) absolutePath(field, value string) {
	switch {
	case value == "":
		c.add(field, "is required")
	case !filepath.IsAbs(value):
		c.add(field, "must be an absolute path")
	}
}

func (c *checker) required(field, value, reason string) {
	if value == "" {
		c.add(field, "is required"+reason)
	}
}

func (f *fileConfig) validate() []string {
	var check checker
	check.absolutePath("data_dir", f.DataDir)
	check.absolutePath("state_dir", f.StateDir)
	f.validateAreas(&check)
	if _, known := logLevels[*f.LogLevel]; !known {
		check.add("log_level", "must be debug, info, warn or error")
	}
	f.Limits.validate(&check)
	f.Disk.validate(&check)
	f.validateCapture(&check)
	if len(f.Clusters) == 0 {
		check.add("clusters", "at least one cluster is required")
	}
	seen := make(map[string]bool, len(f.Clusters))
	for index := range f.Clusters {
		cluster := &f.Clusters[index]
		field := indexPath("clusters", index)
		if seen[cluster.Name] {
			check.add(field+".name", "must be unique")
		}
		seen[cluster.Name] = true
		cluster.validate(&check, field, *f.Limits.MaxBulkTotal)
	}
	return check.problems
}

// validateAreas refuses a data_dir and a state_dir that are equal or lie inside each other, because
// the retention of the buffer could then reach the state or the lock file. A relative path is
// reported by its own check.
func (f *fileConfig) validateAreas(check *checker) {
	if !filepath.IsAbs(f.DataDir) || !filepath.IsAbs(f.StateDir) {
		return
	}
	data, state := filepath.Clean(f.DataDir), filepath.Clean(f.StateDir)
	if isWithin(data, state) || isWithin(state, data) {
		check.add("state_dir", "must not be, contain or lie inside data_dir")
	}
}

// validateCapture checks the limits always and the folder only when the capture is on. The folder
// must stay apart from the buffer and the state: inside the buffer the Agent's paths or the
// retention could reach it.
func (f *fileConfig) validateCapture(check *checker) {
	check.positive("capture_max_age", *f.CaptureMaxAge)
	check.atLeast("capture_max_gb", *f.CaptureMaxGB, 1)
	if int64(*f.CaptureMaxGB) > maxCaptureGB {
		check.add("capture_max_gb", fmt.Sprintf("must be at most %d", int64(maxCaptureGB)))
	}
	if f.ArchiveDir == "" {
		return
	}
	if !filepath.IsAbs(f.ArchiveDir) {
		check.add("archive_dir", "must be an absolute path")
		return
	}
	archive := filepath.Clean(f.ArchiveDir)
	for _, other := range []struct{ field, dir string }{{"data_dir", f.DataDir}, {"state_dir", f.StateDir}} {
		if !filepath.IsAbs(other.dir) {
			continue // reported by its own check
		}
		dir := filepath.Clean(other.dir)
		if isWithin(dir, archive) || isWithin(archive, dir) {
			check.add("archive_dir", "must not be, contain or lie inside "+other.field)
		}
	}
}

// isWithin reports whether child is parent or lies below it. Both must be clean absolute paths.
func isWithin(parent, child string) bool {
	relative, err := filepath.Rel(parent, child)
	if err != nil {
		return false
	}
	return relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func (l *fileLimits) validate(check *checker) {
	check.atLeast("limits.max_bulk_total", *l.MaxBulkTotal, 1)
	check.atLeast("limits.max_unpacked_file_mb", *l.MaxUnpackedFileMB, 1)
	if int64(*l.MaxUnpackedFileMB) > maxUnpackedFileMB {
		check.add("limits.max_unpacked_file_mb", fmt.Sprintf("must be at most %d", int64(maxUnpackedFileMB)))
	}
}

func (d *fileDisk) validate(check *checker) {
	warn, pause := *d.WarnBelowFreeGB, *d.PauseBelowFreeGB
	if pause <= 0 {
		check.add("disk.pause_below_free_gb", "must be positive")
	}
	if pause >= warn {
		check.add("disk.pause_below_free_gb", "must be lower than warn_below_free_gb")
	}
	if uint64(max(warn, 0)) > maxFreeGB {
		check.add("disk.warn_below_free_gb", fmt.Sprintf("must be at most %d", uint64(maxFreeGB)))
	}
}

func (c *fileCluster) validate(check *checker, field string, maxBulkTotal int) {
	c.validateIdentity(check, field)
	c.validateNumbers(check, field)
	c.validateLimits(check, field, maxBulkTotal)
	c.validateServices(check, field)
}

func (c *fileCluster) validateIdentity(check *checker, field string) {
	if !names.Valid(c.Name) {
		check.add(field+".name", "must match "+names.Pattern)
	}
	if !validHost(c.Publisher) {
		check.add(field+".publisher", "must be a bare host name, without scheme, port or path")
	}
	if c.DNSSuffix != "" && !validHost(c.DNSSuffix) {
		check.add(field+".dns_suffix", "must be a DNS name")
	}
	c.validateOverrides(check, field)
	if c.Enabled {
		const reason = " when the cluster is enabled"
		if !c.InsecureSkipVerify {
			check.required(field+".ca_file", c.CAFile, reason+" unless insecure_skip_verify is true")
		}
		check.required(field+".username_file", c.UsernameFile, reason)
		check.required(field+".password_file", c.PasswordFile, reason)
	}
}

// validateOverrides checks the node_overrides. Node names are compared without regard to case, so
// two keys that differ only in case are refused, and the first of them in sorted order is named.
func (c *fileCluster) validateOverrides(check *checker, field string) {
	firstKey := map[string]string{}
	for _, node := range slices.Sorted(maps.Keys(c.NodeOverrides)) {
		address := c.NodeOverrides[node]
		if node == "" || !validAddress(address) {
			check.add(joinPath(field+".node_overrides", node), "must map a node name to a host name or IP address")
		}
		lower := strings.ToLower(node)
		if first, repeated := firstKey[lower]; repeated {
			check.add(joinPath(field+".node_overrides", node), "must not repeat the node name "+first+" in another case")
			continue
		}
		firstKey[lower] = node
	}
}

func validHost(host string) bool {
	return len(host) <= maxHostLength && hostPattern.MatchString(host)
}

func validAddress(address string) bool {
	if validHost(address) {
		return true
	}
	_, err := netip.ParseAddr(address)
	return err == nil
}

func (c *fileCluster) validateNumbers(check *checker, field string) {
	check.port(field+".soap_port", *c.SOAPPort)
	check.positive(field+".buffer_max_age", *c.BufferMaxAge)
	check.positive(field+".live_max_age", *c.LiveMaxAge)
	check.positive(field+".max_lookback", *c.MaxLookback)
	check.atLeastDuration(field+".reconcile_interval", *c.ReconcileInterval, minReconcileInterval)
	check.positive(field+".sdl_deadline", *c.SDLDeadline)
}

func (c *fileCluster) validateLimits(check *checker, field string, maxBulkTotal int) {
	perNode, perCluster := *c.Limits.MaxBulkPerNode, *c.Limits.MaxBulkPerCluster
	check.atLeast(field+".limits.max_bulk_per_node", perNode, 1)
	check.atLeast(field+".limits.max_bulk_per_cluster", perCluster, 1)
	if perCluster > maxBulkTotal {
		check.add(field+".limits.max_bulk_per_cluster", "must not exceed limits.max_bulk_total")
	}
	if perNode > perCluster {
		check.add(field+".limits.max_bulk_per_node", "must not exceed max_bulk_per_cluster")
	}
}

func (c *fileCluster) validateServices(check *checker, field string) {
	if len(c.Services) == 0 {
		check.add(field+".services", "at least one service is required")
	}
	seen := make(map[string]bool, len(c.Services))
	for index := range c.Services {
		service := &c.Services[index]
		serviceField := indexPath(field+".services", index)
		check.required(serviceField+".name", service.Name, "")
		// The spool removes the spaces of a service name for the path, so the rule applies to the rest.
		if service.Name != "" && !names.Valid(strings.ReplaceAll(service.Name, " ", "")) {
			check.add(serviceField+".name", "must match "+names.Pattern+" once spaces are removed")
		}
		if seen[service.Name] {
			check.add(serviceField+".name", "must be unique within the cluster")
		}
		seen[service.Name] = true
		check.atLeastDuration(serviceField+".list_interval", service.ListInterval, minListInterval)
		check.atLeast(serviceField+".priority", service.Priority, 1)
		validateExcludes(check, serviceField+".exclude", service.Exclude)
		validateLiveInclude(check, serviceField+".live_include", service.LiveInclude)
	}
}

// validateLiveInclude rejects a pattern that would put SDL files into the live mode, closed or
// active, because SDL files are fetched once and complete.
func validateLiveInclude(check *checker, field string, patterns []string) {
	validatePatterns(check, field, patterns)
	samples := append([]string{sdlActiveSample}, sdlSamples...)
	for index, pattern := range patterns {
		if selectsSDL(pattern, samples) {
			check.add(indexPath(field, index), "must not select SDL files")
		}
	}
}

func selectsSDL(pattern string, samples []string) bool {
	return IsSDLFamily(pattern) || matchesAny(pattern, samples)
}

func validatePatterns(check *checker, field string, patterns []string) {
	for index, pattern := range patterns {
		if _, err := path.Match(pattern, ""); err != nil {
			check.add(indexPath(field, index), "is not a valid path.Match pattern")
		}
	}
}

func validateExcludes(check *checker, field string, patterns []string) {
	validatePatterns(check, field, patterns)
	for index, pattern := range patterns {
		if excludesSDL(pattern) {
			check.add(indexPath(field, index), "must not exclude SDL files other than .gzo")
		}
	}
}

// IsSDLName reports whether a file name, or an exclude pattern, stands for SDL files that must
// never be dropped: it starts with "sdl" in any case and does not end in .gzo, the active file that
// CUCM is still writing. The log path uses it as the runtime guard of the file classification, and
// Load uses it on the exclude patterns.
func IsSDLName(name string) bool {
	return strings.HasPrefix(strings.ToLower(name), sdlPrefix) && !strings.HasSuffix(name, names.ActiveSuffix)
}

// IsSDLFamily reports whether a file name stands for SDL files in any form: it starts with "sdl"
// in any case, whatever the suffix, so also the active .gzo file. Classify uses it to keep SDL
// files out of the live mode, and Load uses it on live_include.
func IsSDLFamily(name string) bool {
	return strings.HasPrefix(strings.ToLower(name), sdlPrefix)
}

func excludesSDL(pattern string) bool {
	return IsSDLName(pattern) || matchesAny(pattern, sdlSamples)
}

func matchesAny(pattern string, samples []string) bool {
	return slices.ContainsFunc(samples, func(sample string) bool {
		matched, err := path.Match(pattern, sample)
		return err == nil && matched
	})
}
