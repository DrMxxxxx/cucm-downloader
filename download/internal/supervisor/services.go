package supervisor

import (
	"errors"
	"fmt"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

// statusNotActivated is the AST ServiceStatus of a service that is not activated on the node. Only
// this status stops the listing of a service. A stopped service still holds its last logs.
const statusNotActivated = 2

// errNoHostEntry reports that the AST answer holds no Host for a node.
var errNoHostEntry = errors.New("AST gave no entry for the node")

// astServices holds the exact names of the configured log services that AST knows under the same
// name. Matching is exact, because AST also knows services such as "Cisco AXL Tomcat" that
// must not stop the listing of "Cisco Tomcat". A log service not in the set, such as "Cisco Audit
// Logs", has no AST service and is always listed.
var astServices = map[string]bool{
	names.CallManager: true,
	names.CTIManager:  true,
	names.Tomcat:      true,
}

// nodeServiceStates derives what to store and what to skip from the current AST answer of one node.
// The caller has checked that host holds current data.
//
// configured are the configured services, and host the AST services of the node. It returns the
// states of the configured services that AST reports, in configuration order, and the names of those
// whose status is exactly 2. A service not in the set or without an AST entry is neither
// stored nor skipped.
func nodeServiceStates(configured []config.Service, host cucm.HostServices) (states []state.ServiceState, skipped []string) {
	for _, service := range configured {
		if !astServices[service.Name] {
			continue
		}
		status, reported := host.Services[service.Name]
		if !reported {
			continue
		}
		states = append(states, state.ServiceState{Name: service.Name, Status: status})
		if status == statusNotActivated {
			skipped = append(skipped, service.Name)
		}
	}
	return states, skipped
}

// noCurrentData returns why an AST check has no current data for a node, or nil if it has.
//
// callErr is the error of the whole call, states its answer, and node the node name.
func noCurrentData(callErr error, states cucm.ServiceStates, node string) error {
	if callErr != nil {
		return callErr
	}
	host, found := states.Hosts[node]
	switch {
	case !found:
		return errNoHostEntry
	case host.ReturnCode != 0:
		return fmt.Errorf("AST host return code %d", host.ReturnCode)
	default:
		return nil
	}
}
