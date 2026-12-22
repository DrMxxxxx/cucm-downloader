package cucmfake

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

const (
	defaultPublisher = "127.0.0.1"
	defaultUsername  = "axl-user"
	defaultPassword  = "S3cret-pw-Zq81" // synthetic test value, allowlisted in .gitleaks.toml
	fileMode         = 0o600
)

// ClusterOptions describes a cluster whose Publisher is a local test server. Zero values select
// the defaults named at each field.
type ClusterOptions struct {
	// Publisher defaults to 127.0.0.1.
	Publisher string
	// Port is the SOAP port, which the test takes from a server.
	Port int
	// CAPEM is the PEM bundle of ca_file. Without it the cluster has no ca_file, so Insecure must be set.
	CAPEM []byte
	// Insecure sets insecure_skip_verify.
	Insecure bool
	// Username and Password default to synthetic values.
	Username string
	Password string
	// DNSSuffix and Overrides are copied into the cluster.
	DNSSuffix string
	Overrides map[string]string
}

// Port returns the TCP port of the server.
func (s *Server) Port() int {
	parsed, err := url.Parse(s.server.URL)
	if err != nil {
		s.t.Fatalf("cucmfake: parsing %q: %v", s.server.URL, err)
	}
	_, port, err := net.SplitHostPort(parsed.Host)
	if err != nil {
		s.t.Fatalf("cucmfake: splitting %q: %v", parsed.Host, err)
	}
	number, err := strconv.Atoi(port)
	if err != nil {
		s.t.Fatalf("cucmfake: port %q: %v", port, err)
	}
	return number
}

// Options returns the options of a cluster that trusts the server and uses the login of its
// scenario.
func (s *Server) Options() ClusterOptions {
	s.mu.Lock()
	defer s.mu.Unlock()
	return ClusterOptions{
		Port: s.Port(), CAPEM: s.CACertPEM(),
		Username: s.scenario.Username, Password: s.scenario.Password,
	}
}

// LoadCluster builds an enabled cluster through config.Load, so that its Credentials are the real
// type with unexported fields. The files live in t.TempDir().
func LoadCluster(t testing.TB, o ClusterOptions) config.Cluster {
	t.Helper()
	dir := t.TempDir()
	if o.Publisher == "" {
		o.Publisher = defaultPublisher
	}
	if o.Username == "" {
		o.Username = defaultUsername
	}
	if o.Password == "" {
		o.Password = defaultPassword
	}
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), fileMode); err != nil {
			t.Fatal(err)
		}
		return path
	}
	var yaml strings.Builder
	fmt.Fprintf(&yaml, "data_dir: %s\nstate_dir: %s\nclusters:\n  - name: c1\n    enabled: true\n",
		filepath.Join(dir, "data"), filepath.Join(dir, "state"))
	fmt.Fprintf(&yaml, "    publisher: %s\n    soap_port: %d\n", o.Publisher, o.Port)
	fmt.Fprintf(&yaml, "    username_file: %s\n    password_file: %s\n",
		write("user", o.Username+"\n"), write("password", o.Password+"\n"))
	if o.CAPEM != nil {
		fmt.Fprintf(&yaml, "    ca_file: %s\n", write("ca.pem", string(o.CAPEM)))
	}
	if o.Insecure {
		yaml.WriteString("    insecure_skip_verify: true\n")
	}
	if o.DNSSuffix != "" {
		fmt.Fprintf(&yaml, "    dns_suffix: %s\n", o.DNSSuffix)
	}
	if len(o.Overrides) > 0 {
		yaml.WriteString("    node_overrides:\n")
		for node, address := range o.Overrides {
			fmt.Fprintf(&yaml, "      %s: %s\n", node, address)
		}
	}
	yaml.WriteString("    services:\n      - name: Cisco CallManager\n        list_interval: 60s\n        priority: 1\n")
	cfg, err := config.Load(write("config.yaml", yaml.String()))
	if err != nil {
		t.Fatalf("cucmfake: loading the cluster: %v", err)
	}
	return cfg.Clusters[0]
}
