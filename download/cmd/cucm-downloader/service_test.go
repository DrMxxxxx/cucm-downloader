package main

import (
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

func TestSyncDeps_EnabledClustersGetAClientAndDisabledOnesAreSkipped(t *testing.T) {
	// Catches: a disabled cluster (it has no credentials) that gets a client or breaks start, an
	// enabled cluster that is left out and a limit that is not passed on.
	enabled := cucmfake.LoadCluster(t, cucmfake.ClusterOptions{Port: 8443, Insecure: true})
	enabled.Name = "on"
	disabled := config.Cluster{Name: "off", Enabled: false, Publisher: "p"}
	cfg := config.Config{
		Limits:   config.Limits{MaxBulkTotal: 17, MaxUnpackedFileBytes: 12345},
		Clusters: []config.Cluster{disabled, enabled},
	}
	deps, err := syncDeps(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(deps.Clusters) != 1 || deps.Clusters[0].Config.Name != "on" || deps.Clusters[0].Remote == nil {
		t.Fatalf("clusters = %+v, want only the enabled one with a client", deps.Clusters)
	}
	if deps.MaxBulkTotal != 17 || deps.MaxContentBytes != 12345 {
		t.Fatalf("MaxBulkTotal = %d, MaxContentBytes = %d; want 17 and 12345", deps.MaxBulkTotal, deps.MaxContentBytes)
	}
}

func TestSyncDeps_ClientCannotBeBuilt_FailsAndNamesTheCluster(t *testing.T) {
	// Catches: a cluster with an unusable configuration that starts silently without a client, and
	// an error that does not say which cluster it is.
	broken := cucmfake.LoadCluster(t, cucmfake.ClusterOptions{Port: 8443, Insecure: true})
	broken.Name = "broken"
	broken.InsecureSkipVerify = false
	broken.RootCAs = nil
	_, err := syncDeps(config.Config{Clusters: []config.Cluster{broken}}, nil, nil)
	if err == nil || !strings.HasPrefix(err.Error(), "cluster broken: ") {
		t.Fatalf("err = %v, want it to start with the cluster name", err)
	}
}
