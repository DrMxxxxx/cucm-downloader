package config_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

// secret is a synthetic marker that must never appear in an error text or a log line.
const secret = "S3cretValue-Zq81"

const baseYAML = `data_dir: /data
state_dir: /state
clusters:
  - name: cucm1
    publisher: cucm1.example.test
    services:
      - name: SDL
        list_interval: 60s
        priority: 1
`

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func load(t *testing.T, content string) (config.Config, error) {
	t.Helper()
	return config.Load(writeFile(t, t.TempDir(), "config.yaml", content))
}

func mustLoad(t *testing.T, content string) config.Config {
	t.Helper()
	cfg, err := load(t, content)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return cfg
}

// certificatePEM returns a synthetic self-signed certificate.
func certificatePEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test-ca.example.test"},
		NotBefore:    time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		NotAfter:     time.Date(2036, 1, 1, 0, 0, 0, 0, time.UTC),
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// enabledYAML enables the cluster and points at the given secret files.
func enabledYAML(dir, ca, user, password string) string {
	return strings.Replace(baseYAML, `publisher: cucm1.example.test`, fmt.Sprintf(
		"publisher: cucm1.example.test\n    enabled: true\n    ca_file: %s\n    username_file: %s\n    password_file: %s",
		ca, user, password), 1)
}

func TestLoad_MinimalDisabledCluster_AppliesEveryDefaultInBytesAndDurations(t *testing.T) {
	// Catches: a wrong default or unit conversion (GB and MB are decimal, days are 24 h), the
	// emergency brake being on by default, and secrets being required for a disabled
	// cluster.
	cfg := mustLoad(t, baseYAML)
	want := config.Config{
		DataDir: "/data", StateDir: "/state",
		Limits: config.Limits{MaxBulkTotal: 32, MaxUnpackedFileBytes: 1_024_000_000},
		Disk:   config.Disk{WarnBelowBytes: 50_000_000_000, PauseBelowBytes: 20_000_000_000, EmergencyEvict: false},
		// The capture is off, but its limits have defaults.
		Capture: config.Capture{MaxAge: 168 * time.Hour, MaxBytes: 10_000_000_000},
		Clusters: []config.Cluster{{
			Name: "cucm1", Enabled: false, Publisher: "cucm1.example.test",
			SOAPPort: 8443, BufferMaxAge: 30 * time.Minute, LiveMaxAge: 24 * time.Hour, MaxLookback: 168 * time.Hour,
			ReconcileInterval: 15 * time.Minute, SDLDeadline: 10 * time.Minute,
			Limits:   config.ClusterLimits{MaxBulkPerNode: 4, MaxBulkPerCluster: 20},
			Services: []config.Service{{Name: "SDL", ListInterval: time.Minute, Priority: 1}},
		}},
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("config = %+v\nwant     %+v", cfg, want)
	}
	if got := cfg.BufferMaxAges().For("gone"); got != 30*time.Minute {
		t.Fatalf("BufferMaxAges().For(gone) = %v, want 30m", got)
	}
}

func TestLoad_ExplicitValues_AreConvertedAndKept(t *testing.T) {
	// Catches: explicit values being replaced by defaults, and the brake flag being ignored.
	cfg := mustLoad(t, baseYAML+`limits:
  max_bulk_total: 25
  max_unpacked_file_mb: 2
disk:
  warn_below_free_gb: 50
  pause_below_free_gb: 20
  emergency_evict: true
`)
	if cfg.Limits.MaxBulkTotal != 25 || cfg.Limits.MaxUnpackedFileBytes != 2_000_000 {
		t.Fatalf("limits = %+v", cfg.Limits)
	}
	want := config.Disk{WarnBelowBytes: 50_000_000_000, PauseBelowBytes: 20_000_000_000, EmergencyEvict: true}
	if cfg.Disk != want {
		t.Fatalf("disk = %+v, want %+v", cfg.Disk, want)
	}
}

func TestLoad_ExplicitBufferMaxAge_IsUsed(t *testing.T) {
	// Catches: buffer_max_age being ignored in favour of the default.
	yaml := strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    buffer_max_age: 45m", 1)
	if got := mustLoad(t, yaml).Clusters[0].BufferMaxAge; got != 45*time.Minute {
		t.Fatalf("BufferMaxAge = %v, want 45m", got)
	}
}

func TestLoad_EnabledCluster_ReadsSecretsTrimsOneLineEndAndLoadsCA(t *testing.T) {
	// Catches: secrets not read, trailing line ends kept (the password would be wrong), more than
	// one line end trimmed (the password would change), and a missing CA pool.
	dir := t.TempDir()
	ca := writeFile(t, dir, "ca.pem", certificatePEM(t))
	user := writeFile(t, dir, "user", "svc-user\n")
	password := writeFile(t, dir, "pass", "pw-"+secret+"\r\n")
	cfg, err := config.Load(writeFile(t, dir, "config.yaml", enabledYAML(dir, ca, user, password)))
	if err != nil {
		t.Fatal(err)
	}
	cluster := cfg.Clusters[0]
	if cluster.Credentials.Username() != "svc-user" || cluster.Credentials.Password() != "pw-"+secret {
		t.Fatalf("credentials = %q / %q", cluster.Credentials.Username(), cluster.Credentials.Password())
	}
	if cluster.RootCAs == nil || len(cluster.RootCAs.Subjects()) != 1 { //nolint:staticcheck // counts the loaded certificates
		t.Fatalf("RootCAs = %v", cluster.RootCAs)
	}
	// A second line end belongs to the secret.
	password = writeFile(t, dir, "pass2", "pw\n\n")
	cfg, err = config.Load(writeFile(t, dir, "config2.yaml", enabledYAML(dir, ca, user, password)))
	if err != nil || cfg.Clusters[0].Credentials.Password() != "pw\n" {
		t.Fatalf("password = %q, err = %v", cfg.Clusters[0].Credentials.Password(), err)
	}
}

func TestLoad_InvalidInput_IsRejectedByFieldPathAndNeverEchoesAValue(t *testing.T) {
	// Catches: a silently accepted mistake, an error that names no field, an error that
	// repeats a value from the file (a misplaced secret), and an error that does not wrap
	// ErrInvalidConfig.
	cases := []struct {
		name string
		yaml string
		want string
	}{
		{"unknown-top-level-key", baseYAML + "frobnicate: 1\n", "frobnicate: unknown key"},
		{"unknown-nested-key", strings.Replace(baseYAML, "priority: 1", "priority: 1\n        colour: red", 1),
			"clusters[0].services[0].colour: unknown key"},
		{"misspelled-brake-key", baseYAML + "disk:\n  emergency_evicts: true\n", "disk.emergency_evicts: unknown key"},
		{"inline-password", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    password: "+secret, 1),
			"clusters[0].password: unknown key"},
		{"inline-username", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    username: "+secret, 1),
			"clusters[0].username: unknown key"},
		{"inline-token-top-level", baseYAML + "api_token: " + secret + "\n", "api_token: unknown key"},
		{"secret-in-a-duration-field", strings.Replace(baseYAML, "list_interval: 60s", "list_interval: "+secret, 1),
			"clusters[0].services[0].list_interval: must be a duration such as 60s"},
		{"secret-in-a-number-field", strings.Replace(baseYAML, "priority: 1", "priority: "+secret, 1),
			"clusters[0].services[0].priority: must be a whole number"},
		{"secret-in-a-path-field", strings.Replace(baseYAML, "data_dir: /data", "data_dir: "+secret, 1),
			"data_dir: must be an absolute path"},
		{"secret-in-a-host-field", strings.Replace(baseYAML, "cucm1.example.test", "https://"+secret, 1),
			"clusters[0].publisher: must be a bare host name"},
		{"syntax-error-near-a-secret", baseYAML + "password: [" + secret + "\n", "invalid YAML near line"},
		{"duplicate-key", baseYAML + "data_dir: /other\n", "data_dir: duplicate key"},
		{"buffer-age-without-unit", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    buffer_max_age: 30", 1),
			"clusters[0].buffer_max_age: must be a duration such as 60s"},
		{"old-retention-key", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    retention_days: 7", 1),
			"clusters[0].retention_days: unknown key"},
		{"cluster-is-not-a-list", "data_dir: /data\nstate_dir: /state\nclusters: " + secret + "\n", "clusters: must be a list"},
		{"empty-file", "", "the file holds no configuration"},
		{"comment-only-file", "# nothing\n", "the file holds no configuration"},
		{"two-documents", baseYAML + "---\n" + baseYAML, "more than one YAML document"},
		{"relative-state-dir", strings.Replace(baseYAML, "state_dir: /state", "state_dir: state", 1),
			"state_dir: must be an absolute path"},
		{"missing-data-dir", strings.Replace(baseYAML, "data_dir: /data\n", "", 1), "data_dir: is required"},
		{"no-clusters", "data_dir: /data\nstate_dir: /state\nclusters: []\n", "clusters: at least one cluster is required"},
		{"bad-cluster-name", strings.Replace(baseYAML, "name: cucm1", "name: ../x", 1), "clusters[0].name: must match"},
		{"priority-zero", strings.Replace(baseYAML, "priority: 1", "priority: 0", 1), "services[0].priority: must be at least 1"},
		{"list-interval-zero", strings.Replace(baseYAML, "list_interval: 60s", "list_interval: 0s", 1), "services[0].list_interval: must be at least 10s"},
		{"list-interval-negative", strings.Replace(baseYAML, "list_interval: 60s", "list_interval: -1s", 1), "services[0].list_interval: must be at least 10s"},
		{"no-services", "data_dir: /data\nstate_dir: /state\nclusters:\n  - name: cucm1\n    publisher: cucm1.example.test\n    services: []\n",
			"clusters[0].services: at least one service is required"},
		{"sdl-excluded-by-prefix", strings.Replace(baseYAML, "priority: 1", "priority: 1\n        exclude: [\"SDL*\"]", 1),
			"services[0].exclude[0]: must not exclude SDL files"},
		{"sdl-excluded-by-wildcard", strings.Replace(baseYAML, "priority: 1", "priority: 1\n        exclude: [\"*\"]", 1),
			"services[0].exclude[0]: must not exclude SDL files"},
		{"invalid-glob", strings.Replace(baseYAML, "priority: 1", "priority: 1\n        live_include: [\"[a\"]", 1),
			"live_include[0]: is not a valid path.Match pattern"},
		{"max-bulk-total-zero", baseYAML + "limits:\n  max_bulk_total: 0\n", "limits.max_bulk_total: must be at least 1"},
		{"max-unpacked-zero", baseYAML + "limits:\n  max_unpacked_file_mb: 0\n", "limits.max_unpacked_file_mb: must be at least 1"},
		{"per-cluster-above-total", baseYAML + "limits:\n  max_bulk_total: 3\n", "max_bulk_per_cluster: must not exceed limits.max_bulk_total"},
		{"per-node-above-per-cluster", strings.Replace(baseYAML, `publisher: cucm1.example.test`,
			"publisher: cucm1.example.test\n    limits:\n      max_bulk_per_node: 5\n      max_bulk_per_cluster: 4", 1),
			"max_bulk_per_node: must not exceed max_bulk_per_cluster"},
		{"pause-equals-warn", baseYAML + "disk:\n  warn_below_free_gb: 100\n  pause_below_free_gb: 100\n",
			"disk.pause_below_free_gb: must be lower than warn_below_free_gb"},
		{"pause-above-warn", baseYAML + "disk:\n  warn_below_free_gb: 100\n  pause_below_free_gb: 101\n",
			"disk.pause_below_free_gb: must be lower than warn_below_free_gb"},
		{"pause-zero", baseYAML + "disk:\n  pause_below_free_gb: 0\n", "disk.pause_below_free_gb: must be positive"},
		{"buffer-age-zero", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    buffer_max_age: 0s", 1),
			"clusters[0].buffer_max_age: must be positive"},
		{"buffer-age-negative", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    buffer_max_age: -30m", 1),
			"clusters[0].buffer_max_age: must be positive"},
		{"unpacked-overflow", baseYAML + "limits:\n  max_unpacked_file_mb: 9223372036855\n",
			"limits.max_unpacked_file_mb: must be at most 9223372036854"},
		{"warn-overflow", baseYAML + "disk:\n  warn_below_free_gb: 18446744074\n  pause_below_free_gb: 1\n",
			"disk.warn_below_free_gb: must be at most 18446744073"},
		{"port-zero", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    soap_port: 0", 1),
			"soap_port: must be between 1 and 65535"},
		{"port-65536", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    soap_port: 65536", 1),
			"soap_port: must be between 1 and 65535"},
		{"duplicate-cluster-names", baseYAML + "  - name: cucm1\n    publisher: other.example.test\n    services:\n      - name: SDL\n        list_interval: 60s\n        priority: 1\n",
			"clusters[1].name: must be unique"},
		{"duplicate-service-names", strings.Replace(baseYAML, "priority: 1", "priority: 1\n      - name: SDL\n        list_interval: 60s\n        priority: 2", 1),
			"services[1].name: must be unique within the cluster"},
		{"node-override-bad-address", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    node_overrides:\n      sub1: \"not a host!\"", 1),
			"node_overrides.sub1: must map a node name"},
		{"enabled-without-files", strings.Replace(baseYAML, `publisher: cucm1.example.test`, "publisher: cucm1.example.test\n    enabled: true", 1),
			"clusters[0].ca_file: is required when the cluster is enabled"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			yaml := c.yaml
			_, err := load(t, yaml)
			if !errors.Is(err, config.ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %q, want it to contain %q", err.Error(), c.want)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("the error repeats a value from the file: %q", err.Error())
			}
		})
	}
}

func TestLoad_Boundaries_AtTheLimitAreAccepted(t *testing.T) {
	// Catches: an off-by-one in the overflow guards (n is valid, n + 1 is not, see the table
	// above) and a conversion that overflows at the accepted limit. Expected values by hand:
	// 9223372036854 MB = 9,223,372,036,854,000,000 bytes;
	// 18446744073 GB = 18,446,744,073,000,000,000 bytes.
	yaml := baseYAML +
		"limits:\n  max_unpacked_file_mb: 9223372036854\ndisk:\n  warn_below_free_gb: 18446744073\n  pause_below_free_gb: 1\n"
	cfg := mustLoad(t, yaml)
	if got := cfg.Limits.MaxUnpackedFileBytes; got != 9_223_372_036_854_000_000 {
		t.Fatalf("MaxUnpackedFileBytes = %d", got)
	}
	if got := cfg.Disk.WarnBelowBytes; got != 18_446_744_073_000_000_000 {
		t.Fatalf("WarnBelowBytes = %d", got)
	}
	if got := cfg.Disk.PauseBelowBytes; got != 1_000_000_000 {
		t.Fatalf("PauseBelowBytes = %d", got)
	}
}

func TestLoad_PauseOneBelowWarn_IsAccepted(t *testing.T) {
	// Catches: the pause/warn rule being "at most" instead of "lower than" by the other side.
	cfg := mustLoad(t, baseYAML+"disk:\n  warn_below_free_gb: 100\n  pause_below_free_gb: 99\n")
	if cfg.Disk.PauseBelowBytes != 99_000_000_000 || cfg.Disk.WarnBelowBytes != 100_000_000_000 {
		t.Fatalf("disk = %+v", cfg.Disk)
	}
}

func TestLoad_SDLExcludeThatOnlyHitsActiveFiles_IsAccepted(t *testing.T) {
	// Catches: the SDL guard rejecting the allowed exclusion of open .gzo files.
	yaml := strings.Replace(baseYAML, "priority: 1", "priority: 1\n        exclude: [\"SDL*.gzo\", \"Other*.txt\"]", 1)
	if got := mustLoad(t, yaml).Clusters[0].Services[0].Exclude; !reflect.DeepEqual(got, []string{"SDL*.gzo", "Other*.txt"}) {
		t.Fatalf("exclude = %v", got)
	}
}

func TestLoad_AllProblemsAtOnce_AreReportedTogether(t *testing.T) {
	// Catches: an operator having to fix one error per run.
	yaml := strings.Replace(baseYAML, "priority: 1", "priority: 0", 1) + "disk:\n  pause_below_free_gb: 0\n"
	_, err := load(t, yaml)
	if err == nil || !strings.Contains(err.Error(), "services[0].priority") || !strings.Contains(err.Error(), "disk.pause_below_free_gb") {
		t.Fatalf("err = %v", err)
	}
}

func TestLoad_MissingFile_IsInvalidConfig(t *testing.T) {
	// Catches: a missing file leading to a different exit code than a bad file.
	_, err := config.Load(filepath.Join(t.TempDir(), "absent.yaml"))
	if !errors.Is(err, config.ErrInvalidConfig) {
		t.Fatalf("err = %v", err)
	}
}

func TestLoad_SecretFileProblems_AreReportedWithoutRevealingContent(t *testing.T) {
	// Catches: an unreadable or empty secret file passing, a malformed CA bundle passing, and any
	// file content (here the password) appearing in the error text.
	dir := t.TempDir()
	good := certificatePEM(t)
	ca := writeFile(t, dir, "ca.pem", good)
	user := writeFile(t, dir, "user", "svc\n")
	password := writeFile(t, dir, "pass", secret+"\n")
	empty := writeFile(t, dir, "empty", "\n")
	garbage := writeFile(t, dir, "garbage.pem", "not a certificate "+secret)
	noCert := writeFile(t, dir, "nocert.pem", "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n")
	leading := writeFile(t, dir, "leading.pem", "junk before\n"+good)
	missing := filepath.Join(dir, "absent")
	cases := []struct {
		name           string
		ca, user, pass string
		want           string
	}{
		{"username-missing", ca, missing, password, "clusters[0].username_file: cannot be read"},
		{"password-missing", ca, user, missing, "clusters[0].password_file: cannot be read"},
		{"username-empty", ca, empty, password, "clusters[0].username_file: must not be empty"},
		{"password-empty", ca, user, empty, "clusters[0].password_file: must not be empty"},
		{"ca-missing", missing, user, password, "clusters[0].ca_file: cannot be read"},
		{"ca-garbage", garbage, user, password, "clusters[0].ca_file:"},
		{"ca-is-a-key-not-a-certificate", noCert, user, password, "clusters[0].ca_file: block 1 is not a certificate"},
		{"ca-has-text-before-the-block", leading, user, password, "clusters[0].ca_file: holds text that is not PEM"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := config.Load(writeFile(t, dir, "cfg-"+c.name+".yaml", enabledYAML(dir, c.ca, c.user, c.pass)))
			if !errors.Is(err, config.ErrInvalidConfig) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want %q", err, c.want)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("the error contains the secret: %q", err.Error())
			}
		})
	}
}

func TestCredentials_EveryWayOfPrinting_IsRedacted(t *testing.T) {
	// Catches: a password reaching a log line through %v, %+v, %#v, %s, %q, %x, JSON, text
	// marshalling, slog, or a struct that holds the credentials.
	dir := t.TempDir()
	ca := writeFile(t, dir, "ca.pem", certificatePEM(t))
	user := writeFile(t, dir, "user", "user-"+secret+"\n")
	password := writeFile(t, dir, "pass", "pass-"+secret+"\n")
	cfg, err := config.Load(writeFile(t, dir, "config.yaml", enabledYAML(dir, ca, user, password)))
	if err != nil {
		t.Fatal(err)
	}
	credentials := cfg.Clusters[0].Credentials
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
		if got := fmt.Sprintf(verb, credentials); got != "[redacted]" {
			t.Errorf("Sprintf(%s) = %q", verb, got)
		}
		if got := fmt.Sprintf(verb, &credentials); got != "[redacted]" {
			t.Errorf("Sprintf(%s, pointer) = %q", verb, got)
		}
	}
	encoded, err := json.Marshal(credentials)
	if err != nil || string(encoded) != `"[redacted]"` {
		t.Errorf("json = %s, %v", encoded, err)
	}
	if text, err := credentials.MarshalText(); err != nil || string(text) != "[redacted]" {
		t.Errorf("text = %s, %v", text, err)
	}
	var logged strings.Builder
	slog.New(slog.NewJSONHandler(&logged, nil)).Info("loaded", "credentials", credentials, "cluster", cfg.Clusters[0])
	slog.New(slog.NewTextHandler(&logged, nil)).Info("loaded", "credentials", credentials)
	whole := fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg.Clusters[0])
	wholeJSON, _ := json.Marshal(cfg)
	for name, text := range map[string]string{"slog": logged.String(), "struct": whole, "json": string(wholeJSON)} {
		if strings.Contains(text, secret) {
			t.Errorf("%s output leaks a secret: %s", name, text)
		}
	}
	if !strings.Contains(logged.String(), "[redacted]") {
		t.Errorf("slog output has no placeholder: %s", logged.String())
	}
	if credentials.Username() != "user-"+secret || credentials.Password() != "pass-"+secret {
		t.Errorf("the accessors do not return the values")
	}
}
