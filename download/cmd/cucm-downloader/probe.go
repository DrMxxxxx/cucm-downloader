package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
	"github.com/drmxxxxx/cucm-downloader/download/internal/supervisor"
)

// errProbeFailed is returned when at least one call of the probe failed.
var errProbeFailed = errors.New("probe: at least one call failed")

func runProbe(opts options, stdout, stderr io.Writer) int {
	cfg, err := config.Load(opts.configPath)
	if err != nil {
		return fail(stderr, err)
	}
	cluster, client, err := newClusterClient(cfg, opts, commandNameProbe)
	if err != nil {
		return fail(stderr, err)
	}
	ctx, stop := signalContext()
	defer stop()
	if err := probe(ctx, stdout, cluster, client, time.Now); err != nil {
		return fail(stderr, err)
	}
	return exitOK
}

// enabledCluster picks the cluster a command works on. Without a name it takes the only enabled one.
// Only an enabled cluster has credentials. command prefixes the error messages.
func enabledCluster(cfg config.Config, name, command string) (config.Cluster, error) {
	var enabled []config.Cluster
	for _, cluster := range cfg.Clusters {
		if cluster.Enabled && (name == "" || cluster.Name == name) {
			enabled = append(enabled, cluster)
		}
	}
	switch {
	case len(enabled) == 1:
		return enabled[0], nil
	case len(enabled) == 0 && name != "":
		return config.Cluster{}, fmt.Errorf("%s: no enabled cluster named %q", command, name)
	case len(enabled) == 0:
		return config.Cluster{}, fmt.Errorf("%s: no cluster is enabled", command)
	default:
		return config.Cluster{}, fmt.Errorf("%s: several clusters are enabled, name one with --cluster", command)
	}
}

// probe calls each API once, read-only, and prints the result of every call. It stores nothing: the
// file of GetOneFile is read and discarded. A failed call is printed and does not stop the later
// calls that do not depend on it.
//
// ctx stops the probe, out receives the report, cluster and remote say where to call, and now is the
// clock that times the calls.
//
// It returns errProbeFailed if any call failed.
func probe(ctx context.Context, out io.Writer, cluster config.Cluster, remote supervisor.Remote, now func() time.Time) error {
	if cluster.InsecureSkipVerify {
		fmt.Fprintln(out, "warning: TLS verification is OFF for this cluster")
	}
	p := &prober{ctx: ctx, out: out, now: now}
	nodes := p.listNodes(remote)
	if len(nodes) == 0 {
		return p.result()
	}
	p.listServiceStates(remote, nodes)
	if len(cluster.Services) == 0 {
		return p.result()
	}
	node, service := nodes[0].Name, cluster.Services[0].Name
	p.listServiceLogs(remote, nodes, node, service)
	file, found := p.selectLogFiles(remote, node, service)
	if found {
		p.getOneFile(remote, node, file)
	}
	return p.result()
}

// prober runs the calls of one probe and counts the failures.
type prober struct {
	ctx      context.Context
	out      io.Writer
	now      func() time.Time
	failures int
}

func (p *prober) result() error {
	if p.failures > 0 {
		return errProbeFailed
	}
	return nil
}

// report prints one line for a call and counts a failure.
func (p *prober) report(operation string, started time.Time, err error, detail string) {
	elapsed := p.now().Sub(started).Round(time.Millisecond)
	if err != nil {
		p.failures++
		fmt.Fprintf(p.out, "%s: FAILED after %s: %v\n", operation, elapsed, err)
		return
	}
	fmt.Fprintf(p.out, "%s: ok in %s, %s\n", operation, elapsed, detail)
}

func (p *prober) listNodes(remote supervisor.Remote) []cucm.Node {
	started := p.now()
	nodes, err := remote.ListNodes(p.ctx, "")
	names := make([]string, len(nodes))
	for index, node := range nodes {
		names[index] = node.Name + "(" + node.Usage + ")"
	}
	p.report("GetClusterInfoList", started, err, fmt.Sprintf("%d nodes: %s", len(nodes), strings.Join(names, " ")))
	return nodes
}

// listServiceStates asks the Publisher for the AST service states. A host counts as matched if it
// belongs to one of nodes.
func (p *prober) listServiceStates(remote supervisor.Remote, nodes []cucm.Node) {
	started := p.now()
	states, err := remote.ListServiceStates(p.ctx, "", nodes)
	p.report("getServiceInfoRequest", started, err,
		fmt.Sprintf("%d hosts, %d unmatched", len(states.Hosts)+len(states.Unmatched), len(states.Unmatched)))
}

// listServiceLogs asks the Publisher for the service lists of all nodes, as the service does.
func (p *prober) listServiceLogs(remote supervisor.Remote, nodes []cucm.Node, node, service string) {
	started := p.now()
	logs, err := remote.ListServiceLogs(p.ctx, "", nodes)
	offered := slices.Contains(logs.Nodes[node], service)
	p.report("listNodeServiceLogs", started, err,
		fmt.Sprintf("%d nodes, %d unmatched, configured service %q offered on %s: %t",
			len(logs.Nodes), len(logs.Unmatched), service, node, offered))
}

// selectLogFiles lists once without a date filter and returns the smallest closed file, which is the
// cheapest one to download.
func (p *prober) selectLogFiles(remote supervisor.Remote, node, service string) (cucm.RemoteFile, bool) {
	started := p.now()
	files, err := remote.SelectLogFiles(p.ctx, node, service, nil)
	var smallest cucm.RemoteFile
	found := false
	for _, file := range files {
		if strings.HasSuffix(file.Name, names.ClosedSuffix) && (!found || file.Size < smallest.Size) {
			smallest, found = file, true
		}
	}
	p.report("selectLogFiles", started, err,
		fmt.Sprintf("node %s, service %q, %d files, %d closed candidate", node, service, len(files), boolCount(found)))
	return smallest, found
}

func boolCount(value bool) int {
	if value {
		return 1
	}
	return 0
}

// getOneFile downloads one file and discards it. It compares the transferred bytes with the listed
// size, which is the first check the log path makes.
func (p *prober) getOneFile(remote supervisor.Remote, node string, file cucm.RemoteFile) {
	started := p.now()
	body, err := remote.GetOneFile(p.ctx, node, file.AbsolutePath)
	if err != nil {
		p.report("GetOneFile", started, err, "")
		return
	}
	size, copyErr := io.Copy(io.Discard, body)
	err = errors.Join(copyErr, body.Close())
	if err == nil && size != file.Size {
		err = fmt.Errorf("received %d bytes, listed %d", size, file.Size)
	}
	p.report("GetOneFile", started, err, fmt.Sprintf("%q, %d bytes", file.Name, size))
}
