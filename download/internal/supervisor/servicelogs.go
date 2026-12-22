package supervisor

import (
	"context"
	"errors"
	"slices"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

// checkServiceLogs warns about configured services that a started node does not offer. It only
// warns, because the service names are unverified against a live system and an empty list shows the
// same fault. One call to the Publisher covers all nodes. If that call fails, each
// started node that is not the Publisher is asked itself.
//
// nodes is the full node list of this refresh and started the nodes whose worker just began.
//
// Like ListNodes and ListServiceStates, these calls are not behind the syncer's auth guard. A
// rejected login or a missing right is returned, so that the cluster pauses.
//
// It returns an error only for a rejected login or a missing right. A cancelled context ends the
// check without error.
func (r *clusterRunner) checkServiceLogs(ctx context.Context, nodes, started []cucm.Node) error {
	logs, err := r.cluster.Remote.ListServiceLogs(ctx, "", nodes)
	if err == nil {
		for _, name := range logs.Unmatched {
			r.deps.Log.Warn("service list names no node, ignored", "cluster", r.name(), "name", name)
		}
		for _, node := range started {
			r.warnAboutServices(node.Name, logs.Nodes[node.Name])
		}
		return nil
	}
	if errors.Is(err, cucm.ErrAuth) {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	for _, node := range started {
		if ctx.Err() != nil {
			return nil
		}
		if node.Usage == cucm.UsagePublisher {
			r.deps.Log.Warn("service list unavailable", "cluster", r.name(), "node", node.Name, "error", err)
			continue
		}
		own, ownErr := r.cluster.Remote.ListServiceLogs(ctx, node.Name, nodes)
		switch {
		case ownErr == nil:
			r.warnAboutServices(node.Name, own.Nodes[node.Name])
		case errors.Is(ownErr, cucm.ErrAuth):
			return ownErr
		case ctx.Err() != nil:
			return nil
		default:
			r.deps.Log.Warn("service list unavailable", "cluster", r.name(), "node", node.Name, "error", ownErr)
		}
	}
	return nil
}

// warnAboutServices logs what the service list of one node says about the configured services. An
// answer that names no service says nothing about the node, for example while a Subscriber cannot
// reach the Publisher, so it gets one warning and no check.
func (r *clusterRunner) warnAboutServices(node string, offered []string) {
	if len(offered) == 0 {
		r.deps.Log.Warn("service list empty, configured services not checked", "cluster", r.name(), "node", node)
		return
	}
	for _, service := range missingServices(r.cluster.Config.Services, offered) {
		r.deps.Log.Warn("service not offered by the node", "cluster", r.name(), "node", node, "service", service)
	}
}

// missingServices returns the names of the configured services that offered does not contain, in
// configuration order. The comparison is exact.
func missingServices(configured []config.Service, offered []string) []string {
	var missing []string
	for _, service := range configured {
		if !slices.Contains(offered, service.Name) {
			missing = append(missing, service.Name)
		}
	}
	return missing
}
