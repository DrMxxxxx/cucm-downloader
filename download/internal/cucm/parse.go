package cucm

import (
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"strconv"
	"strings"
)

const (
	elementFile       = "File"
	elementFault      = "faultstring"
	elementReturn     = "listNodeServiceLogsReturn"
	maxFaultTextRunes = 200
)

type fileXML struct {
	Name         string `xml:"name"`
	AbsolutePath string `xml:"absolutepath"`
	Size         string `xml:"filesize"`
	ModifiedDate string `xml:"modifiedDate"`
}

// walk calls visit for every start element. visit may decode the element, which consumes it. It
// reads body to its end, so a cut-off body is an error.
func walk(body io.Reader, visit func(decoder *xml.Decoder, start xml.StartElement) error) error {
	decoder := xml.NewDecoder(body)
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if start, isStart := token.(xml.StartElement); isStart {
			if err := visit(decoder, start); err != nil {
				return err
			}
		}
	}
}

// parseFiles reads every File element wherever it sits.
func parseFiles(body io.Reader) ([]RemoteFile, error) {
	var files []RemoteFile
	err := walk(body, func(decoder *xml.Decoder, start xml.StartElement) error {
		if start.Name.Local != elementFile {
			return nil
		}
		var raw fileXML
		if err := decoder.DecodeElement(&raw, &start); err != nil {
			return err
		}
		size, err := strconv.ParseInt(strings.TrimSpace(raw.Size), 10, 64)
		if err != nil || size < 0 {
			return errors.New("a file has no valid size")
		}
		path := strings.TrimSpace(raw.AbsolutePath)
		if path == "" {
			return errors.New("a file has no absolute path")
		}
		files = append(files, RemoteFile{
			Name:         strings.TrimSpace(raw.Name),
			AbsolutePath: path,
			ModifiedDate: strings.TrimSpace(raw.ModifiedDate),
			Size:         size,
		})
		return nil
	})
	return files, err
}

type serviceLogsXML struct {
	Name  string   `xml:"name"`
	Items []string `xml:"ServiceLog>item"`
}

// parseServiceLogs matches each block of the answer to a node, as the AST parser does. A block
// without a name belongs to the host that was asked. A block that matches no node is
// listed in Unmatched under the name that was matched: trimmed, or the asked host if the block
// had none. Two blocks for one node, or a name that fits two nodes, are an error.
func parseServiceLogs(body io.Reader, asked string, nodes []Node) (ServiceLogs, error) {
	logs := ServiceLogs{Nodes: make(map[string][]string)}
	err := walk(body, func(decoder *xml.Decoder, start xml.StartElement) error {
		if start.Name.Local != elementReturn {
			return nil
		}
		var raw serviceLogsXML
		if err := decoder.DecodeElement(&raw, &start); err != nil {
			return err
		}
		name := strings.TrimSpace(raw.Name)
		if name == "" {
			name = asked
		}
		node, matched, err := matchNode(name, nodes)
		if err != nil {
			return err
		}
		if !matched {
			logs.Unmatched = append(logs.Unmatched, name)
			return nil
		}
		if _, twice := logs.Nodes[node.Name]; twice {
			return errors.New("two service lists match the node " + node.Name)
		}
		services := make([]string, 0, len(raw.Items))
		for _, item := range raw.Items {
			services = append(services, strings.TrimSpace(item))
		}
		logs.Nodes[node.Name] = services
		return nil
	})
	return logs, err
}

// parseFault returns the fault text of a SOAP fault, or "" if the body holds none.
func parseFault(body []byte) string {
	var text string
	// A malformed body simply yields no fault text, and the caller reports the HTTP status.
	_ = walk(bytes.NewReader(body), func(decoder *xml.Decoder, start xml.StartElement) error {
		if start.Name.Local != elementFault || text != "" {
			return nil
		}
		var content string
		if err := decoder.DecodeElement(&content, &start); err != nil {
			return err
		}
		text = shorten(strings.TrimSpace(content))
		return nil
	})
	return text
}

func shorten(text string) string {
	runes := []rune(text)
	if len(runes) <= maxFaultTextRunes {
		return text
	}
	return string(runes[:maxFaultTextRunes])
}
