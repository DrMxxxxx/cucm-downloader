package cucm

import (
	"errors"
	"strings"
	"testing"
)

// The two real header spellings of CUCM 15.0.1.
const (
	axis2Type = `multipart/related; boundary=MIMEBoundaryurn_uuid_0A1B2C; type="application/xop+xml"; ` +
		`start="<0.urn:uuid:0A1B2C@apache.org>"; start-info="text/xml"`
	axis1Type = "multipart/related; type=\"text/xml\"; start=\"<A01>\"; \tboundary=\"----=_Part_0_100.200\""
)

// axis2Answer builds an answer of the shape of Axis2, with the Content-ID header that is no XML.
func axis2Answer(boundary string, envelope string) string {
	return "--" + boundary + "\r\nContent-Type: application/xop+xml; charset=utf-8; type=\"text/xml\"\r\n" +
		"Content-Transfer-Encoding: binary\r\nContent-ID: <0.urn:uuid:0A1B2C@apache.org>\r\n\r\n" +
		envelope + "\r\n--" + boundary + "--\r\n"
}

func TestSoapEnvelope_Axis2Multipart_ReturnsExactlyTheFirstPart(t *testing.T) {
	// Catches: an envelope that still carries the delimiter, the part headers or the CRLF before the
	// closing delimiter, which makes the XML parser fail on the real answer. The envelope holds a
	// line break inside, which must survive.
	const envelope = "<e:Envelope>\r\n<e:Body/></e:Envelope>"
	got, err := soapEnvelope(axis2Type, []byte(axis2Answer("MIMEBoundaryurn_uuid_0A1B2C", envelope)))
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if string(got) != envelope {
		t.Fatalf("envelope = %q, want %q", got, envelope)
	}
}

func TestSoapEnvelope_TwoParts_ReturnsTheFirstOnly(t *testing.T) {
	// Catches: the attachment appended to the envelope, or the last part taken for the root.
	body := "--B\r\nContent-Type: text/xml\r\n\r\n<first/>\r\n--B\r\nContent-Type: text/plain\r\n\r\nsecond\r\n--B--\r\n"
	got, err := soapEnvelope("multipart/related; boundary=B", []byte(body))
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if string(got) != "<first/>" {
		t.Fatalf("envelope = %q, want %q", got, "<first/>")
	}
}

func TestSoapEnvelope_Axis1QuotedBoundaryWithTab_ReturnsTheFirstPart(t *testing.T) {
	// Catches: a boundary parser that fails on the tab or the quotes of the Axis1 header.
	body := "\r\n--" + "----=_Part_0_100.200" + "\r\nContent-Type: text/xml\r\n\r\n<env/>\r\n------=_Part_0_100.200--\r\n"
	got, err := soapEnvelope(axis1Type, []byte(body))
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if string(got) != "<env/>" {
		t.Fatalf("envelope = %q, want %q", got, "<env/>")
	}
}

func TestSoapEnvelope_NotMultipart_ReturnsTheBodyUnchanged(t *testing.T) {
	// Catches: AXL answers (plain XML) being cut or rejected, and a header that cannot be parsed
	// turning a good answer into an error. The body even looks like multipart to prove that the
	// header alone decides.
	const body = "--B\r\n\r\n<plain/>\r\n--B--\r\n"
	cases := map[string]string{
		"text-xml":           "text/xml; charset=utf-8",
		"text-xml-no-space":  "text/xml;charset=utf-8",
		"empty-header":       "",
		"unparsable-header":  "multipart/related; boundary",
		"not-a-media-type":   "garbage",
		"multipart-in-param": "text/xml; note=multipart/related",
	}
	for name, header := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := soapEnvelope(header, []byte(body))
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if string(got) != body {
				t.Fatalf("body = %q, want it unchanged", got)
			}
		})
	}
}

func TestSoapEnvelope_MultipartWithoutBoundary_IsAnError(t *testing.T) {
	// Catches: a multipart answer without boundary taken for plain XML, which would feed
	// delimiters to the XML parser, or a panic on the empty boundary.
	for _, header := range []string{"multipart/related", "multipart/related; type=\"text/xml\"", `multipart/related; boundary=""`} {
		got, err := soapEnvelope(header, []byte("--B\r\n\r\n<x/>\r\n--B--\r\n"))
		if !errors.Is(err, errMultipartWithoutBoundary) {
			t.Fatalf("header %q: err = %v, want errMultipartWithoutBoundary", header, err)
		}
		if got != nil {
			t.Fatalf("header %q: got %q with the error, want nil", header, got)
		}
	}
}

func TestSoapEnvelope_MultipartWithoutPart_IsAnError(t *testing.T) {
	// Catches: an empty envelope returned without error for an answer that holds no part.
	for name, body := range map[string]string{
		"only-the-closing-delimiter": "--B--\r\n",
		"empty-body":                 "",
		"no-delimiter-at-all":        "<plain/>",
	} {
		t.Run(name, func(t *testing.T) {
			got, err := soapEnvelope("multipart/related; boundary=B", []byte(body))
			if !errors.Is(err, errNoEnvelopePart) {
				t.Fatalf("err = %v, want errNoEnvelopePart", err)
			}
			if got != nil {
				t.Fatalf("got %q with the error, want nil", got)
			}
		})
	}
}

func TestSoapEnvelope_TruncatedMultipart_IsAnError(t *testing.T) {
	// Catches: a cut answer handed on as a complete envelope (a half envelope would then fail
	// later with a misleading XML error, or worse parse as an empty list).
	cases := map[string]string{
		"cut-in-the-part-body":        "--B\r\nContent-Type: text/xml\r\n\r\n<env><half",
		"cut-before-the-closing-line": "--B\r\nContent-Type: text/xml\r\n\r\n<env/>\r\n",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := soapEnvelope("multipart/related; boundary=B", []byte(body))
			if err == nil {
				t.Fatalf("got %q without an error", got)
			}
			if errors.Is(err, errNoEnvelopePart) || errors.Is(err, errMultipartWithoutBoundary) {
				t.Fatalf("err = %v, want the broken-answer error", err)
			}
			if !strings.Contains(err.Error(), "broken") {
				t.Fatalf("err = %v, want it to say the answer is broken", err)
			}
			if got != nil {
				t.Fatalf("got %q with the error, want nil", got)
			}
		})
	}
}

func TestMultipartBoundary_Table_ReadsTheBoundaryOfBothServers(t *testing.T) {
	// Catches: a parser that keeps the quotes, stops at the tab or at the first parameter, takes
	// the start or type value for the boundary, or reports a boundary for non-multipart types.
	cases := []struct {
		name   string
		header string
		want   string
		found  bool
	}{
		{"axis1-quoted-after-tab", axis1Type, "----=_Part_0_100.200", true},
		{"axis2-unquoted-followed-by-parameters", axis2Type, "MIMEBoundaryurn_uuid_0A1B2C", true},
		{"boundary-last", `multipart/related; type="text/xml"; boundary=XYZ`, "XYZ", true},
		{"quoted-boundary-with-spaces-and-equals", `multipart/mixed; boundary="a b=c"`, "a b=c", true},
		{"upper-case-names", "MULTIPART/RELATED; BOUNDARY=Up", "Up", true},
		{"other-multipart-subtype", "multipart/form-data; boundary=f", "f", true},
		{"plain-xml", "text/xml; charset=utf-8", "", false},
		{"boundary-parameter-on-a-non-multipart-type", "text/xml; boundary=X", "", false},
		{"multipart-without-boundary", "multipart/related; type=\"text/xml\"", "", false},
		{"multipart-with-empty-boundary", `multipart/related; boundary=""`, "", false},
		{"empty-header", "", "", false},
		{"garbage", "///", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, found := multipartBoundary(c.header)
			if got != c.want || found != c.found {
				t.Fatalf("multipartBoundary(%q) = (%q, %v), want (%q, %v)", c.header, got, found, c.want, c.found)
			}
		})
	}
}

func TestSoapEnvelope_CutInThePartHeaders_IsAnErrorAndYieldsNothing(t *testing.T) {
	// Catches: an answer that ends inside the first part's headers handed on as an empty envelope.
	// The standard library reports this as a missing part, so only the error itself is pinned.
	got, err := soapEnvelope("multipart/related; boundary=B", []byte("--B\r\nContent-Type: text/xml"))
	if err == nil {
		t.Fatalf("got %q without an error", got)
	}
	if got != nil {
		t.Fatalf("got %q with the error, want nil", got)
	}
}
