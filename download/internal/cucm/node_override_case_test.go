package cucm_test

import (
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

// The client looks a node up in node_overrides by its lower-case name, as config.Load keeps
// the keys.

func TestNodeOverrides_KeyInMixedCase_IsFoundForTheNodeInAnyCaseAndOnlyForThatNode(t *testing.T) {
	// The override is written "SuB1" and mapped to localhost, which is where the probe server runs.
	// The Publisher host does not exist, so a request can only arrive through the override. Expected by
	// hand: via "sub1", "SUB1", "Sub1" and "sUb1" each reach the probe (4 requests), and via "sub2.elsewhere.example" (a name outside the domain, with no override) is
	// refused with ErrProtocol before any request is sent (still 4). Catches: an override that is
	// looked up by the node name as given (only the exact case would hit), a lower-cased key that is
	// not found for a lower-case node, and an unknown node that reaches the server.
	probe := newASTProbe(t, okAnswer(labCluster(labNode("sub1", ""))), okAnswer(""))
	options := probe.options()
	options.Publisher, options.Insecure, options.CAPEM = "cucm1.example.test", true, nil
	options.Overrides = map[string]string{"SuB1": "localhost"}
	client := newClient(t, options, testLimits())
	for _, via := range []string{"sub1", "SUB1", "Sub1", "sUb1"} {
		if nodes, err := client.ListNodes(ctx, via); err != nil || len(nodes) != 1 {
			t.Fatalf("ListNodes via %q = %v, %v; want one node through the override", via, nodes, err)
		}
	}
	if got := len(probe.requests()); got != 4 {
		t.Fatalf("the probe saw %d requests, want 4", got)
	}
	_, err := client.ListNodes(ctx, "sub2.elsewhere.example")
	onlyKind(t, err, cucm.ErrProtocol)
	if got := len(probe.requests()); got != 4 {
		t.Fatalf("a request went out for the unknown node: %d requests", got)
	}
}
