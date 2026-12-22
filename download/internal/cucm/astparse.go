package cucm

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/drmxxxxx/cucm-downloader/download/internal/names"
)

const (
	rootClusterInfo = "GetClusterInformationListReply"
	rootServiceInfo = "PreCannedReplies"

	elementHost    = "Host"
	elementService = "Service"

	attrReturnCode = "ReturnCode"
	attrErrorCode  = "ErrorCode"

	usageSubscriber = "Subscriber"
)

// UsagePublisher is the Node.Usage of the Publisher. Every other node is a Subscriber.
const UsagePublisher = "Publisher"

type clusterReplyXML struct {
	Nodes []clusterNodeXML `xml:"NodeList>Node"`
}

type clusterNodeXML struct {
	HostName string `xml:"HostName,attr"`
	FQDN     string `xml:"FQDN,attr"`
}

type serviceReplyXML struct {
	Reply *struct {
		Hosts []hostXML `xml:"Host"`
	} `xml:"getServiceInfoReply"`
}

type hostXML struct {
	Name       string       `xml:"Name,attr"`
	ReturnCode string       `xml:"ReturnCode,attr"`
	Services   []serviceXML `xml:"Service"`
}

type serviceXML struct {
	Name   string `xml:"ServiceName,attr"`
	Status string `xml:"ServiceStatus,attr"`
}

// newASTDecoder returns a decoder for a body that utf8Reader has already turned into UTF-8. The
// charset reader accepts the two labels AST uses as identity and rejects every other one.
func newASTDecoder(body io.Reader) *xml.Decoder {
	decoder := xml.NewDecoder(body)
	decoder.CharsetReader = func(label string, input io.Reader) (io.Reader, error) {
		switch strings.ToLower(label) {
		case charsetUTF8, charsetLatin1:
			return input, nil
		default:
			return nil, fmt.Errorf("unsupported charset %q", label)
		}
	}
	return decoder
}

// answerChecker is the token source of the decoder of an AST answer. It checks the root element
// and the codes of every element it passes on, so that one pass decodes and checks the
// answer. An ErrorCode other than 0 is a bad request (ErrProtocol), a ReturnCode other than 0 on
// any element but Host and Service means no data (ErrUnavailable), and malformed XML is
// ErrProtocol.
type answerChecker struct {
	decoder   *xml.Decoder
	operation string
	root      string
	seenRoot  bool

	// failure is the first error Token returned, other than the end of the answer.
	failure error
}

func (a *answerChecker) Token() (xml.Token, error) {
	token, err := a.decoder.Token()
	if errors.Is(err, io.EOF) {
		if !a.seenRoot {
			return nil, a.fail(fail(ErrProtocol, a.operation, "the answer holds no element"))
		}
		return nil, io.EOF
	}
	if err != nil {
		return nil, a.fail(failCause(ErrProtocol, a.operation, err))
	}
	start, isStart := token.(xml.StartElement)
	if !isStart {
		return token, nil
	}
	if !a.seenRoot && start.Name.Local != a.root {
		return nil, a.fail(fail(ErrProtocol, a.operation, "unexpected root element "+start.Name.Local))
	}
	a.seenRoot = true
	if err := checkCodes(start, a.operation); err != nil {
		return nil, a.fail(err)
	}
	return token, nil
}

func (a *answerChecker) fail(err error) error {
	if a.failure == nil {
		a.failure = err
	}
	return err
}

// decodeAnswer decodes an AST answer that came with HTTP 200 into reply in one pass and checks all
// of it: the root, the codes and the syntax up to the end, also behind the element that reply
// takes. A failed check is returned unchanged, any other failure is ErrProtocol.
func decodeAnswer(body io.Reader, operation, root string, reply any) error {
	checker := &answerChecker{decoder: newASTDecoder(body), operation: operation, root: root}
	if err := xml.NewTokenDecoder(checker).Decode(reply); err != nil {
		if checker.failure != nil {
			return checker.failure
		}
		return failCause(ErrProtocol, operation, err)
	}
	for {
		_, err := checker.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func checkCodes(start xml.StartElement, operation string) error {
	for _, attr := range start.Attr {
		switch attr.Name.Local {
		case attrErrorCode:
			code, err := strconv.Atoi(strings.TrimSpace(attr.Value))
			if err != nil {
				return fail(ErrProtocol, operation, "AST error code is not a number")
			}
			if code != 0 {
				return fail(ErrProtocol, operation, "AST error code "+strconv.Itoa(code))
			}
		case attrReturnCode:
			if start.Name.Local == elementHost || start.Name.Local == elementService {
				continue
			}
			code, err := strconv.Atoi(strings.TrimSpace(attr.Value))
			if err != nil {
				return fail(ErrProtocol, operation, "AST return code is not a number")
			}
			if code != 0 {
				return fail(ErrUnavailable, operation, "AST return code "+strconv.Itoa(code))
			}
		}
	}
	return nil
}

// parseClusterNodes reads the answer of GetClusterInfoList.
//
// body is the UTF-8 answer, read once, and publisher the configured Publisher, which marks the node whose
// HostName or FQDN equals it, ignoring case. It returns the nodes in the order of the answer, or an
// error that wraps ErrUnavailable for a non-zero return code and ErrProtocol for anything else.
func parseClusterNodes(body io.Reader, publisher string) ([]Node, error) {
	var reply clusterReplyXML
	if err := decodeAnswer(body, operationClusterInfo, rootClusterInfo, &reply); err != nil {
		return nil, err
	}
	if len(reply.Nodes) == 0 {
		return nil, fail(ErrProtocol, operationClusterInfo, "the answer holds no node")
	}
	nodes := make([]Node, 0, len(reply.Nodes))
	seen := make(map[string]bool, len(reply.Nodes))
	for _, raw := range reply.Nodes {
		node, err := clusterNode(raw, publisher)
		if err != nil {
			return nil, failCause(ErrProtocol, operationClusterInfo, err)
		}
		key := strings.ToLower(node.Name)
		if seen[key] {
			return nil, fail(ErrProtocol, operationClusterInfo, "two nodes have the host name "+node.Name)
		}
		seen[key] = true
		nodes = append(nodes, node)
	}
	return nodes, nil
}

func clusterNode(raw clusterNodeXML, publisher string) (Node, error) {
	name := strings.TrimSpace(raw.HostName)
	if name == "" {
		return Node{}, errors.New("a node has no HostName")
	}
	if !names.Valid(name) {
		return Node{}, errors.New("a node name is not a valid host name")
	}
	fqdn := strings.TrimSpace(raw.FQDN)
	if fqdn != "" && (!names.Valid(fqdn) || !strings.Contains(fqdn, ".")) {
		return Node{}, errors.New("a node FQDN is not a valid domain name")
	}
	usage := usageSubscriber
	if strings.EqualFold(name, publisher) || (fqdn != "" && strings.EqualFold(fqdn, publisher)) {
		usage = UsagePublisher
	}
	return Node{Name: name, Usage: usage, FQDN: fqdn}, nil
}

// parseServiceStates reads the answer of getServiceInfoRequest.
//
// body is the UTF-8 answer, read once, and nodes the nodes the Hosts are matched to, by exact comparison of the
// Host name with Name or FQDN, ignoring case. It returns the states per node name, or an error that
// wraps ErrUnavailable for a non-zero return code and ErrProtocol for anything else.
func parseServiceStates(body io.Reader, nodes []Node) (ServiceStates, error) {
	var reply serviceReplyXML
	if err := decodeAnswer(body, operationServiceInfo, rootServiceInfo, &reply); err != nil {
		return ServiceStates{}, err
	}
	if reply.Reply == nil {
		return ServiceStates{}, fail(ErrProtocol, operationServiceInfo, "the answer holds no getServiceInfoReply")
	}
	states := ServiceStates{Hosts: make(map[string]HostServices, len(reply.Reply.Hosts))}
	for _, raw := range reply.Reply.Hosts {
		host, err := hostServices(raw)
		if err != nil {
			return ServiceStates{}, failCause(ErrProtocol, operationServiceInfo, err)
		}
		node, matched, err := matchNode(strings.TrimSpace(raw.Name), nodes)
		if err != nil {
			return ServiceStates{}, failCause(ErrProtocol, operationServiceInfo, err)
		}
		if !matched {
			states.Unmatched = append(states.Unmatched, raw.Name)
			continue
		}
		if _, twice := states.Hosts[node.Name]; twice {
			return ServiceStates{}, fail(ErrProtocol, operationServiceInfo, "two hosts match the node "+node.Name)
		}
		states.Hosts[node.Name] = host
	}
	return states, nil
}

// hostServices converts one Host. A Host with a non-zero code holds no states, whatever it carries.
func hostServices(raw hostXML) (HostServices, error) {
	code, err := strconv.Atoi(strings.TrimSpace(raw.ReturnCode))
	if err != nil {
		return HostServices{}, errors.New("a host has no numeric ReturnCode")
	}
	host := HostServices{ReturnCode: code, Services: make(map[string]int, len(raw.Services))}
	if code != 0 {
		return host, nil
	}
	for _, service := range raw.Services {
		name := strings.TrimSpace(service.Name)
		if name == "" {
			return HostServices{}, errors.New("a service has no ServiceName")
		}
		status, err := strconv.Atoi(strings.TrimSpace(service.Status))
		if err != nil {
			return HostServices{}, errors.New("a service has no numeric ServiceStatus")
		}
		if _, twice := host.Services[name]; twice {
			return HostServices{}, errors.New("a host lists the service " + name + " twice")
		}
		host.Services[name] = status
	}
	return host, nil
}

// matchNode finds the node a Host name belongs to. An empty name or FQDN never matches. A name that
// fits two nodes is an error, because guessing would give one node the states of another.
func matchNode(host string, nodes []Node) (Node, bool, error) {
	if host == "" {
		return Node{}, false, nil
	}
	var found []Node
	for _, node := range nodes {
		if strings.EqualFold(host, node.Name) || (node.FQDN != "" && strings.EqualFold(host, node.FQDN)) {
			found = append(found, node)
		}
	}
	switch len(found) {
	case 0:
		return Node{}, false, nil
	case 1:
		return found[0], true, nil
	default:
		return Node{}, false, errors.New("the host " + host + " matches several nodes")
	}
}
