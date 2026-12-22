package config_test

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

// Node names are compared without regard to case. Load lower-cases the keys of
// node_overrides, and two keys that differ only in case are refused.

// withOverrides returns baseYAML with the given lines below node_overrides of the cluster cucm1.
func withOverrides(lines ...string) string {
	block := "publisher: cucm1.example.test\n    node_overrides:\n"
	for _, line := range lines {
		block += "      " + line + "\n"
	}
	return strings.Replace(baseYAML, "publisher: cucm1.example.test\n", block, 1)
}

func TestLoad_NodeOverrideKeys_AreLoweredAndTheAddressesAreLeftAlone(t *testing.T) {
	// Keys in upper, mixed and lower case, with a hyphen and a digit. Expected by hand: all keys are
	// lower case afterwards, the three entries are kept, and the values keep their case. Catches: keys
	// that stay as written (a node reported as CUCM-SUB1 would miss its override), values that are
	// lowered too (a host name is not changed), and an entry lost or merged.
	cfg := mustLoad(t, withOverrides(`CUCM-SUB1: "192.0.2.2"`, `Sub2: Host.Example.Test`, `sub3: "192.0.2.4"`))
	want := map[string]string{"cucm-sub1": "192.0.2.2", "sub2": "Host.Example.Test", "sub3": "192.0.2.4"}
	if got := cfg.Clusters[0].NodeOverrides; !reflect.DeepEqual(got, want) {
		t.Fatalf("NodeOverrides = %v, want %v", got, want)
	}
}

func TestLoad_NoNodeOverrides_StaysEmpty(t *testing.T) {
	// Catches: an invented entry, and a panic on the nil map.
	if got := mustLoad(t, baseYAML).Clusters[0].NodeOverrides; len(got) != 0 {
		t.Fatalf("NodeOverrides = %v, want none", got)
	}
}

func TestLoad_SameNodeNameInAnotherCaseInTwoClusters_IsAccepted(t *testing.T) {
	// The rule is per cluster. Catches: a check that spans all clusters.
	second := "  - name: cucm2\n    publisher: cucm2.example.test\n    node_overrides:\n      sub1: 192.0.2.9\n    services:\n      - name: SDL\n        list_interval: 60s\n        priority: 1\n"
	cfg := mustLoad(t, withOverrides(`SUB1: "192.0.2.2"`)+second)
	if a, b := cfg.Clusters[0].NodeOverrides["sub1"], cfg.Clusters[1].NodeOverrides["sub1"]; a != "192.0.2.2" || b != "192.0.2.9" {
		t.Fatalf("overrides = %v and %v", cfg.Clusters[0].NodeOverrides, cfg.Clusters[1].NodeOverrides)
	}
}

func TestLoad_NodeOverrideKeysThatDifferOnlyInCase_AreRefusedAndNameTheFirstOfThemInSortedOrder(t *testing.T) {
	// Keys in sorted order are SUB1, Sub1, sub1 (upper case sorts first). Expected by hand: the first
	// one, SUB1, is accepted, and each of the others gets its own error that names SUB1:
	//   clusters[0].node_overrides.Sub1: must not repeat the node name SUB1 in another case
	//   clusters[0].node_overrides.sub1: must not repeat the node name SUB1 in another case
	// Catches: a duplicate that is silently merged (one address wins by map order), an error that
	// names the wrong key or none, only the first duplicate reported, and an error for the first key.
	_, err := load(t, withOverrides(`sub1: "192.0.2.3"`, `SUB1: "192.0.2.1"`, `Sub1: "192.0.2.2"`))
	if !errors.Is(err, config.ErrInvalidConfig) {
		t.Fatalf("err = %v, want ErrInvalidConfig", err)
	}
	for _, want := range []string{
		"clusters[0].node_overrides.Sub1: must not repeat the node name SUB1 in another case",
		"clusters[0].node_overrides.sub1: must not repeat the node name SUB1 in another case",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %q, want it to contain %q", err.Error(), want)
		}
	}
	if strings.Contains(err.Error(), "node_overrides.SUB1") {
		t.Errorf("err = %q, the first key must not be reported", err.Error())
	}
}

func TestLoad_TwoKeysThatDifferInCaseAndInMoreThanCase_AreAccepted(t *testing.T) {
	// Catches: a comparison that is too coarse, such as the first letter or the length.
	cfg := mustLoad(t, withOverrides(`Sub1: "192.0.2.1"`, `sub2: "192.0.2.2"`, `Sub-1: "192.0.2.3"`))
	want := map[string]string{"sub1": "192.0.2.1", "sub2": "192.0.2.2", "sub-1": "192.0.2.3"}
	if got := cfg.Clusters[0].NodeOverrides; !reflect.DeepEqual(got, want) {
		t.Fatalf("NodeOverrides = %v, want %v", got, want)
	}
}

func TestLoad_CaseDuplicateWithABadAddress_ReportsBothProblems(t *testing.T) {
	// "A" sorts before "a", so "A" is the first key. The address of "a" is not a host. Expected by hand:
	// the address error for a and the repeat error for a, which names A. Catches: a duplicate check
	// that hides the address check.
	_, err := load(t, withOverrides(`A: 192.0.2.1`, `a: "not a host!"`))
	if !errors.Is(err, config.ErrInvalidConfig) {
		t.Fatalf("err = %v, want ErrInvalidConfig", err)
	}
	for _, want := range []string{
		"clusters[0].node_overrides.a: must map a node name to a host name or IP address",
		"clusters[0].node_overrides.a: must not repeat the node name A in another case",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %q, want it to contain %q", err.Error(), want)
		}
	}
}
