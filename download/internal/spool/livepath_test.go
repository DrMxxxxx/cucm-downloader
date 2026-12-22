package spool_test

import (
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

func TestSplitLivePath_Path_ClusterNodeOk(t *testing.T) {
	// Catches: a short path or an empty cluster or node accepted (the same rules as the sweep of the
	// live mode), and the wrong segments returned.
	tests := []struct {
		name    string
		in      string
		cluster string
		node    string
		ok      bool
	}{
		{"valid", "live/cucm1/node1/Cisco Tomcat/file.log", "cucm1", "node1", true},
		{"deeper", "live/cucm1/node1/svc/sub/dir/file.log", "cucm1", "node1", true},
		{"four segments", "live/cucm1/node1/file.log", "", "", false},
		{"empty", "", "", "", false},
		{"empty cluster", "live//node1/svc/file.log", "", "node1", false},
		{"empty node", "live/cucm1//svc/file.log", "cucm1", "", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cluster, node, ok := spool.SplitLivePath(test.in)
			if cluster != test.cluster || node != test.node || ok != test.ok {
				t.Fatalf("SplitLivePath(%q) = %q, %q, %v; want %q, %q, %v",
					test.in, cluster, node, ok, test.cluster, test.node, test.ok)
			}
		})
	}
}
