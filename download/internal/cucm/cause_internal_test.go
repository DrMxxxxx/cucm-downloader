package cucm

import (
	"encoding/xml"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestFailCause_Wraps_KindAndCauseWithTheTextOfTheCause(t *testing.T) {
	// Catches: a cause flattened to text (errors.As could not reach it) and a changed error text.
	cause := &xml.SyntaxError{Msg: "bad", Line: 3}
	err := failCause(ErrProtocol, "op", cause)
	var syntax *xml.SyntaxError
	if !errors.Is(err, ErrProtocol) || !errors.As(err, &syntax) || syntax != cause {
		t.Fatalf("err = %v, want it to reach ErrProtocol and the cause", err)
	}
	if want := "cucm: unexpected response: op: XML syntax error on line 3: bad"; err.Error() != want {
		t.Fatalf("text %q, want %q", err.Error(), want)
	}
}

func TestParseClusterNodes_BrokenXML_ReachesTheSyntaxErrorAndErrProtocolWithTheSameText(t *testing.T) {
	// Catches: a parse error of the AST answer that is flattened with err.Error().
	_, err := parseClusterNodes(strings.NewReader(`<GetClusterInformationListReply ErrorCode="0"><NodeList></GetClusterInformationListReply>`), "pub")
	var syntax *xml.SyntaxError
	if !errors.Is(err, ErrProtocol) || !errors.As(err, &syntax) {
		t.Fatalf("err = %v, want ErrProtocol and *xml.SyntaxError", err)
	}
	if want := "cucm: unexpected response: GetClusterInfoList: " + syntax.Error(); err.Error() != want {
		t.Fatalf("text %q, want %q", err.Error(), want)
	}
	if errors.Is(err, io.EOF) {
		t.Fatalf("err = %v must not look like EOF", err)
	}
}
