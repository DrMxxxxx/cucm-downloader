package logsync

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// absorbProbe is a LiveMirror whose Absorb records whether the successor key is in flight while the
// absorb runs.
type absorbProbe struct {
	node     *nodeRun
	key      state.FileKey
	during   bool
	absorbed int
}

func (p *absorbProbe) Refresh(context.Context, live.Job, live.Fetch, time.Time) (live.Outcome, error) {
	return live.Outcome{}, nil
}

func (p *absorbProbe) Absorb(_ context.Context, _ live.Job, _ state.DiscoveredFile, _ live.Fetch, _ live.StoreClosed, _ time.Time) (live.Outcome, error) {
	p.absorbed++
	p.during = p.node.isInflight(p.key)
	return live.Outcome{Sealed: true}, nil
}

func newProbeRun(t *testing.T) (*nodeRun, *absorbProbe, liveJob) {
	t.Helper()
	probe := &absorbProbe{}
	syncer := NewSyncer(config.Cluster{Name: "c1"}, 1<<20, Deps{
		Live: probe, Now: func() time.Time { return time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC) },
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	node := newNodeRun(syncer, "n1")
	key := state.FileKey{Cluster: "c1", Node: "n1", RemotePath: "/a/calllogs_00000001.txt.gz", RemoteModified: "m", RemoteSize: 10}
	probe.node, probe.key = node, key
	successor := state.DiscoveredFile{Key: key, Service: "Cisco CallManager", Name: "calllogs_00000001.txt.gz"}
	job := liveJob{
		key:       liveKey{kind: liveKindAbsorb, remotePath: key.RemotePath},
		successor: &successor,
		job:       live.Job{Cluster: "c1", Node: "n1", Service: "Cisco CallManager", RemotePath: "/a/calllogs_00000001.txt.gzo"},
	}
	return node, probe, job
}

func TestRunLive_Absorb_MarksTheSuccessorKeyInFlightForTheWholeJobAndClearsItAfterwards(t *testing.T) {
	// The guard that keeps the bulk lane away from the successor key. Catches: a guard that is never
	// set (the bulk lane fetches and stores the same version), and one that is not cleared (the row
	// could never be fetched again after a failed store).
	node, probe, job := newProbeRun(t)
	node.runLive(context.Background(), job)
	if probe.absorbed != 1 || !probe.during {
		t.Fatalf("absorbed %d times, in flight during the absorb: %v; want 1 and true", probe.absorbed, probe.during)
	}
	if node.isInflight(probe.key) {
		t.Fatal("the key is still in flight after the absorb")
	}
}

func TestRunLive_Absorb_KeepsTheFlagOfABulkDownloadThatIsInFlightAlready(t *testing.T) {
	// claimInflight returns false for a key that a bulk download holds, and that download keeps its
	// flag. Catches: an absorb that clears the flag of a running download, so that the dispatcher
	// would start a second download of the same version.
	node, probe, job := newProbeRun(t)
	node.setInflight(probe.key, true)
	node.runLive(context.Background(), job)
	if !probe.during {
		t.Fatal("the key was not in flight during the absorb")
	}
	if !node.isInflight(probe.key) {
		t.Fatal("the absorb cleared the flag of the bulk download that was in flight")
	}
}

func TestClaimInflight_FreeKeyIsClaimedOnceAndAHeldKeyIsRefused(t *testing.T) {
	// Catches: a claim that succeeds twice, and one that reports false for a free key.
	node, _, _ := newProbeRun(t)
	key := state.FileKey{Cluster: "c1", Node: "n1", RemotePath: "/x", RemoteModified: "m", RemoteSize: 1}
	if !node.claimInflight(key) {
		t.Fatal("first claim of a free key = false, want true")
	}
	if node.claimInflight(key) {
		t.Fatal("second claim of a held key = true, want false")
	}
	if !node.isInflight(key) {
		t.Fatal("the key is not in flight after the claim")
	}
	node.setInflight(key, false)
	if !node.claimInflight(key) {
		t.Fatal("claim after the release = false, want true")
	}
}
