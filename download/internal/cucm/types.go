package cucm

import (
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

// Credentials is the login of a cluster. It redacts itself when printed.
type Credentials = config.Credentials

// Node is one CUCM server of a cluster. Name is the short host name. Usage is Publisher or
// Subscriber. FQDN is the fully qualified name the cluster reports for the node, or "".
type Node struct {
	Name  string
	Usage string
	FQDN  string
}

// HostServices is what AST reports for one node. ReturnCode is the Host return code, and 0 means
// current data. Services maps an AST service name to its raw ServiceStatus (0 down, 1 up, 2 not
// activated, 3 stopping, 4 starting, 5 down by admin). It is empty if ReturnCode is not 0.
type HostServices struct {
	ReturnCode int
	Services   map[string]int
}

// ServiceStates is the answer of getServiceInfoRequest. Hosts is keyed by Node.Name. Unmatched holds
// the raw names of the Hosts that match no node.
type ServiceStates struct {
	Hosts     map[string]HostServices
	Unmatched []string
}

// ServiceLogs is the answer of listNodeServiceLogs. Nodes is keyed by Node.Name: a block that names
// no service has a key with an empty list, and a node without a block has no key. Unmatched holds
// the raw names of the blocks that match no node.
type ServiceLogs struct {
	Nodes     map[string][]string
	Unmatched []string
}

// RemoteFile is one entry of a file listing. ModifiedDate is CUCM's own text and is never parsed.
type RemoteFile struct {
	Name         string
	AbsolutePath string
	ModifiedDate string
	Size         int64
}

// TimeWindow is an absolute time range for a listing. Both ends are used in UTC with minute
// resolution.
type TimeWindow struct {
	From time.Time
	To   time.Time
}

// Limits holds the timeouts and size limits of a Client. All values must be positive.
type Limits struct {
	// ConnectTimeout covers the TCP connect and the TLS handshake.
	ConnectTimeout time.Duration
	// HeaderTimeout is the wait for the response headers.
	HeaderTimeout time.Duration
	// RequestTimeout is the total time of every call except GetOneFile.
	RequestTimeout time.Duration
	// StallTimeout aborts a download that delivers no data for this long.
	StallTimeout time.Duration
	// DownloadTimeout is the total time of one GetOneFile.
	DownloadTimeout time.Duration
	// MaxResponseBytes limits every response except the file of GetOneFile.
	MaxResponseBytes int64
	// ASTInterval is the least time between the starts of two AST requests of one cluster.
	ASTInterval time.Duration
}

const (
	defaultConnectTimeout   = 10 * time.Second
	defaultHeaderTimeout    = 60 * time.Second
	defaultRequestTimeout   = 2 * time.Minute
	defaultStallTimeout     = 60 * time.Second
	defaultDownloadTimeout  = 30 * time.Minute
	defaultMaxResponseBytes = 64 << 20
	defaultASTInterval      = time.Second
)

// DefaultLimits returns the default limits.
func DefaultLimits() Limits {
	return Limits{
		ConnectTimeout:   defaultConnectTimeout,
		HeaderTimeout:    defaultHeaderTimeout,
		RequestTimeout:   defaultRequestTimeout,
		StallTimeout:     defaultStallTimeout,
		DownloadTimeout:  defaultDownloadTimeout,
		MaxResponseBytes: defaultMaxResponseBytes,
		ASTInterval:      defaultASTInterval,
	}
}

func (l Limits) valid() bool {
	return l.ConnectTimeout > 0 && l.HeaderTimeout > 0 && l.RequestTimeout > 0 &&
		l.StallTimeout > 0 && l.DownloadTimeout > 0 && l.MaxResponseBytes > 0 && l.ASTInterval > 0
}
