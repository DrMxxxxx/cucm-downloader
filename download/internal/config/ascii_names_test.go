package config_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

func TestLoad_ClusterNameWithNonASCIILetter_IsRejectedNamingTheField(t *testing.T) {
	// Catches: the ASCII rule for cluster names being dropped, so that a cluster called Köln is
	// accepted at start and every file of it fails later in the spool with ErrInvalidName. The error must
	// name the field and must not repeat the value.
	for name, cluster := range map[string]string{
		"umlaut": "Köln", "polish": "Żółć", "arabic": "محمد", "cjk": "山田", "emoji": "lab😀", "cyrillic": "Иван",
		"umlaut-after-ascii": "labü", "fullwidth-digit": "lab１",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := load(t, strings.Replace(baseYAML, "name: cucm1", "name: "+cluster, 1))
			if !errors.Is(err, config.ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
			if !strings.Contains(err.Error(), "clusters[0].name: must match") {
				t.Fatalf("err = %q, want it to name clusters[0].name", err.Error())
			}
			if strings.Contains(err.Error(), cluster) {
				t.Fatalf("the error repeats the value %q: %q", cluster, err.Error())
			}
		})
	}
}

func TestLoad_ServiceNameWithNonASCIILetter_IsRejectedNamingTheField(t *testing.T) {
	// Catches: the ASCII rule for service names (cluster, node and service names stay ASCII; the
	// config check fails at start naming the field) not being checked at load. The service name
	// becomes a directory name in the spool, so a name with an umlaut is accepted at start and then
	// refused for every file.
	for name, service := range map[string]string{"umlaut": "Cisco CallManagér", "arabic": "محمد", "cjk": "山田"} {
		t.Run(name, func(t *testing.T) {
			_, err := load(t, strings.Replace(baseYAML, "name: SDL", "name: "+service, 1))
			if !errors.Is(err, config.ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
			if !strings.Contains(err.Error(), "clusters[0].services[0].name") {
				t.Fatalf("err = %q, want it to name clusters[0].services[0].name", err.Error())
			}
		})
	}
}

func TestLoad_ASCIIClusterAndServiceNames_AreStillAccepted(t *testing.T) {
	// Catches: an ASCII rule that is too strict, such as one that refuses the space in the CUCM service name
	// "Cisco CallManager" (the spool removes the space) or a dot, an underscore and a hyphen in a cluster name.
	yaml := strings.Replace(strings.Replace(baseYAML, "name: cucm1", "name: Lab-1_a.b", 1), "name: SDL", "name: Cisco CallManager", 1)
	cfg := mustLoad(t, yaml)
	if got := cfg.Clusters[0].Name; got != "Lab-1_a.b" {
		t.Fatalf("cluster name = %q, want Lab-1_a.b", got)
	}
	if got := cfg.Clusters[0].Services[0].Name; got != "Cisco CallManager" {
		t.Fatalf("service name = %q, want %q", got, "Cisco CallManager")
	}
}
