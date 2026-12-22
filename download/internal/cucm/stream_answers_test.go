package cucm_test

import (
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

// SOAP and AST answers are streamed through one limited reader. The limit on the wire bytes,
// the error classes and the decoding of iso-8859-1 are the ones of the version that read the whole
// body first. These tests use the public client only, so the same file runs against both versions.

const oneFile = "<name>a</name><absolutepath>/a</absolutepath><filesize>1</filesize><modifiedDate>d</modifiedDate>"

var wantOneFile = []cucm.RemoteFile{{Name: "a", AbsolutePath: "/a", ModifiedDate: "d", Size: 1}}

func soapClient(t *testing.T, limit int64, contentType, body string) *cucm.Client {
	t.Helper()
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeRaw(w, http.StatusOK, contentType, body)
	})
	limits := testLimits()
	limits.MaxResponseBytes = limit
	return server.client(t, limits)
}

func TestSoapLimit_PlainAnswer_PassesAtTheLimitAndFailsOneByteMoreWherever_TheExtraByteSits(t *testing.T) {
	// The limit is 700 bytes of the wire body. The padding is whitespace and sits either behind the
	// envelope or inside the text of an element, so the byte that crosses the limit comes after the
	// parser is done (the rest of the body must still be checked) or while the parser reads. Expected by
	// hand: a body of limit - 1 and limit bytes returns the one file, limit + 1 is ErrTooLarge, and so
	// is a body of limit + 60 that is cut inside the element, where the parser sees a cut-off body but
	// the verdict must be ErrTooLarge, not ErrProtocol. Catches: an off-by-one in either direction, a
	// limit that only counts what the parser read, a parse error that hides the too-large verdict, and a
	// body that is read without any limit.
	const limit = 700
	base := fileAnswer(oneFile)
	for _, where := range []string{"behind-the-envelope", "inside-an-element"} {
		build := func(length int) string {
			padding := strings.Repeat(" ", length-len(base))
			if where == "behind-the-envelope" {
				return base + padding
			}
			return strings.Replace(base, "<modifiedDate>d</modifiedDate>", "<modifiedDate>d"+padding+"</modifiedDate>", 1)
		}
		for _, c := range []struct {
			name   string
			length int
			ok     bool
		}{{"limit-minus-one", limit - 1, true}, {"limit", limit, true}, {"limit-plus-one", limit + 1, false}, {"limit-plus-sixty", limit + 60, false}} {
			t.Run(where+"/"+c.name, func(t *testing.T) {
				body := build(c.length)
				if len(body) != c.length {
					t.Fatalf("test bug: body has %d bytes, want %d", len(body), c.length)
				}
				files, err := soapClient(t, limit, "text/xml; charset=utf-8", body).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
				if c.ok {
					if err != nil || !slices.Equal(files, wantOneFile) {
						t.Fatalf("SelectLogFiles = %+v, %v; want the one file", files, err)
					}
					return
				}
				onlyKind(t, err, cucm.ErrTooLarge)
			})
		}
	}
}

func TestSoapLimit_MultipartAnswer_CountsTheWholeWireBodyNotOnlyTheEnvelope(t *testing.T) {
	// The Axis2 answer is a multipart body. The limit counts all of its bytes: the boundary lines and
	// the part headers too, and an epilogue behind the closing boundary. Expected by hand: with the
	// padding inside the envelope or in the epilogue, a whole body of limit - 1 and limit bytes
	// works, and limit + 1 is ErrTooLarge. Catches: a limit that applies to the envelope only (the
	// body would be allowed to be larger by the framing), one that stops counting after the first
	// part, and an epilogue that is not read to the end.
	const limit = 2000
	inner := strings.Replace(filesAnswer, "<ns1:modifiedDate>d</ns1:modifiedDate>", "<ns1:modifiedDate>d@@</ns1:modifiedDate>", 1)
	for _, where := range []string{"inside-the-envelope", "epilogue-after-the-closing-boundary"} {
		build := func(length int) string {
			if where == "epilogue-after-the-closing-boundary" {
				plain := xopBody(strings.Replace(inner, "@@", "", 1))
				return plain + strings.Repeat(" ", length-len(plain))
			}
			plain := xopBody(strings.Replace(inner, "@@", "", 1))
			return xopBody(strings.Replace(inner, "@@", strings.Repeat(" ", length-len(plain)), 1))
		}
		for _, c := range []struct {
			name   string
			length int
			ok     bool
		}{{"limit-minus-one", limit - 1, true}, {"limit", limit, true}, {"limit-plus-one", limit + 1, false}} {
			t.Run(where+"/"+c.name, func(t *testing.T) {
				body := build(c.length)
				if len(body) != c.length {
					t.Fatalf("test bug: body has %d bytes, want %d", len(body), c.length)
				}
				files, err := soapClient(t, limit, xopType, body).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
				if c.ok {
					if err != nil || len(files) != 2 || files[1].ModifiedDate != "d" {
						t.Fatalf("SelectLogFiles = %+v, %v; want the two files", files, err)
					}
					return
				}
				onlyKind(t, err, cucm.ErrTooLarge)
			})
		}
	}
}

func TestSoapLimit_ListServiceLogs_FollowsTheSameLimit(t *testing.T) {
	// Catches: a limit that is wired for SelectLogFiles only.
	const limit = 900
	answer := func(padding int) string {
		return soapOpen + `<listNodeServiceLogsResponse><listNodeServiceLogsReturn><name>cucm1</name><ServiceLog><item>Cisco CallManager</item>` +
			`</ServiceLog></listNodeServiceLogsReturn></listNodeServiceLogsResponse>` + soapClose + strings.Repeat(" ", padding)
	}
	pad := limit - len(answer(0))
	for _, c := range []struct {
		name string
		pad  int
		ok   bool
	}{{"limit", pad, true}, {"limit-plus-one", pad + 1, false}} {
		t.Run(c.name, func(t *testing.T) {
			client := soapClient(t, limit, "text/xml", answer(c.pad))
			got, err := client.ListServiceLogs(ctx, publisherNode, []cucm.Node{{Name: "cucm1"}})
			if c.ok {
				if err != nil || !slices.Equal(got.Nodes["cucm1"], []string{"Cisco CallManager"}) {
					t.Fatalf("ListServiceLogs = %+v, %v", got, err)
				}
				return
			}
			onlyKind(t, err, cucm.ErrTooLarge)
		})
	}
}

func TestSoapMultipart_BrokenShapes_AreErrProtocol(t *testing.T) {
	// Each case is a multipart answer that is damaged in one way. Expected: ErrProtocol and no other
	// class, as when the whole body was read first. Catches: a damage that is taken for an empty
	// result (nil error and no files), one that becomes ErrUnavailable or ErrTooLarge, and a broken
	// part header or a cut inside the envelope that is passed to the XML parser as text.
	complete := xopBody(filesAnswer)
	cases := []struct {
		name        string
		contentType string
		body        string
	}{
		{"no-boundary-parameter", `multipart/related; type="application/xop+xml"`, complete},
		{"empty-body", xopType, ""},
		{"only-the-closing-boundary", xopType, "--" + xopBoundary + "--\r\n"},
		{"no-boundary-line-in-the-body", xopType, "just some text without any boundary\r\n"},
		{"part-header-without-a-colon", xopType, "--" + xopBoundary + "\r\nthis is not a header line\r\n\r\n<envelope/>\r\n--" + xopBoundary + "--\r\n"},
		{"cut-before-the-closing-boundary", xopType, strings.TrimSuffix(complete, "\r\n--"+xopBoundary+"--\r\n")},
		{"cut-inside-the-envelope", xopType, complete[:len(complete)/2]},
		{"cut-right-after-the-part-headers", xopType, complete[:strings.Index(complete, "\r\n\r\n")+4]},
		{"part-is-not-xml", xopType, "--" + xopBoundary + "\r\nContent-Type: text/plain\r\n\r\nnot xml at all <<<\r\n--" + xopBoundary + "--\r\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			files, err := soapClient(t, 1<<20, c.contentType, c.body).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
			if err == nil {
				t.Fatalf("SelectLogFiles = %+v and no error for a broken answer", files)
			}
			onlyKind(t, err, cucm.ErrProtocol)
		})
	}
}

func TestSoapMultipart_SecondPartAndEpilogue_AreIgnored(t *testing.T) {
	// The envelope is the first part. A second part (an attachment) and an epilogue follow. Expected by
	// hand: the two files of filesAnswer, no error. Catches: a reader that fails on content after the
	// first part, and one that takes the second part for part of the envelope.
	body := strings.TrimSuffix(xopBody(filesAnswer), "--"+xopBoundary+"--\r\n") +
		"--" + xopBoundary + "\r\nContent-Type: application/octet-stream\r\n\r\n<<<binary \x00\x01 not xml>>>\r\n--" + xopBoundary + "--\r\nepilogue text\r\n"
	files, err := soapClient(t, 1<<20, xopType, body).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	if err != nil || len(files) != 2 || files[0].Name != "a.txt" || files[1].Name != "b.txt" {
		t.Fatalf("SelectLogFiles = %+v, %v; want a.txt and b.txt", files, err)
	}
}

func TestSoapAnswer_ConnectionDropsMidBody_IsErrUnavailableNotErrProtocol(t *testing.T) {
	// The server promises 5000 bytes, sends the first part of a valid envelope and closes the
	// connection. A parser sees a cut-off document, but the transfer failed, so the class is the one of
	// a network failure. Catches: a failed transfer that is reported as a protocol error because the
	// parser failed first (the sync loop would then treat a flaky network as a broken CUCM).
	server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		w.Header().Set("Content-Type", "text/xml")
		w.Header().Set("Content-Length", "5000")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(fileAnswer(oneFile)[:80]))
		flush(w)
		panic(http.ErrAbortHandler)
	})
	_, err := server.client(t, testLimits()).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	onlyKind(t, err, cucm.ErrUnavailable)
}

func TestAstAnswer_ConnectionDropsMidBody_IsErrUnavailableNotErrProtocol(t *testing.T) {
	// The same for AST, where the parser reads a stream through a token reader. Catches: a token
	// reader that turns the transfer error into a protocol error.
	probe := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		w.Header().Set("Content-Type", astLatin1Type)
		w.Header().Set("Content-Length", "5000")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(labCluster(labNode("h1", ""))[:60]))
		flush(w)
		panic(http.ErrAbortHandler)
	})
	err := listNodes(probe.client(t, testLimits()))
	onlyKind(t, err, cucm.ErrUnavailable)
}

func TestAstLimit_Latin1AndUtf8_CountTheWireBytesAndPassAtTheLimit(t *testing.T) {
	// The service name holds the latin-1 bytes E9 and FC, which are two bytes each once decoded. The limit
	// counts the wire bytes, so a latin-1 body of exactly the limit passes although its UTF-8 form is
	// longer, and one byte more fails. A UTF-8 body with the same text behaves the same on its own
	// length. Expected by hand: the name decoded is "Cisco éü" in every passing case. Catches: a limit
	// applied to the decoded bytes (the latin-1 body would fail at the limit), a limit applied twice,
	// and a padding byte after the root that is not counted.
	const limit = 800
	const name = "Cisco éü"
	body := labServices(labHost("h1", "0", labService(name, "1")))
	cases := []struct {
		name        string
		contentType string
		wire        func(text string) []byte
	}{
		{"latin-1", astLatin1Type, func(text string) []byte { return latin1Bytes(text) }},
		{"utf-8", "text/xml; charset=utf-8", func(text string) []byte { return []byte(text) }},
		{"no-charset", "text/xml", func(text string) []byte { return []byte(text) }},
	}
	for _, c := range cases {
		wireLength := len(c.wire(body))
		for _, step := range []struct {
			name string
			pad  int // wire length = limit + pad
			ok   bool
		}{{"limit-minus-one", -1, true}, {"limit", 0, true}, {"limit-plus-one", 1, false}} {
			t.Run(c.name+"/"+step.name, func(t *testing.T) {
				text := body + strings.Repeat(" ", limit+step.pad-wireLength)
				answer := astAnswer{http.StatusOK, c.contentType, c.wire(text)}
				if len(answer.body) != limit+step.pad {
					t.Fatalf("test bug: %d wire bytes, want %d", len(answer.body), limit+step.pad)
				}
				limits := testLimits()
				limits.MaxResponseBytes = limit
				client := newASTProbe(t, answer, answer).client(t, limits)
				got, err := client.ListServiceStates(ctx, "", nodesOf("h1"))
				if step.ok {
					if err != nil || !reflect.DeepEqual(got.Hosts["h1"].Services, map[string]int{name: 1}) {
						t.Fatalf("services = %v, err %v; want %q", got.Hosts["h1"].Services, err, name)
					}
					return
				}
				onlyKind(t, err, cucm.ErrTooLarge)
				if len(got.Hosts) != 0 {
					t.Fatalf("a failed call returned states: %+v", got)
				}
			})
		}
	}
}

func TestAstLimit_BodyCutInsideAnElement_IsErrTooLargeNotErrProtocol(t *testing.T) {
	// A valid answer that is 300 bytes longer than the limit, with the long part inside the text of a
	// service name, so that the limit cuts the document inside an attribute value. The parser sees a
	// broken document, but the cause is the limit. Catches: a token reader that reports the syntax
	// error of the cut instead of the verdict of the transfer.
	const limit = 700
	name := "Cisco " + strings.Repeat("x", 600)
	answer := okAnswer(labServices(labHost("h1", "0", labService(name, "1"))))
	limits := testLimits()
	limits.MaxResponseBytes = limit
	_, err := newASTProbe(t, answer, answer).client(t, limits).ListServiceStates(ctx, "", nodesOf("h1"))
	onlyKind(t, err, cucm.ErrTooLarge)
}

func TestAstLatin1_BigBodyWithHighBytesAcrossReadBoundaries_IsDecodedExactly(t *testing.T) {
	// 700 services whose names hold every latin-1 letter from U+00C0 to U+00FF in turn, so the body is
	// far larger than the 4 KiB that the converter reads at once, and a name with 6000 high bytes that is
	// larger than the buffer of any single read of the XML parser. Every expected name is built by the
	// test from its number. Catches: a converter that drops or repeats bytes at its chunk boundary, one
	// that loses the rest of an encoded chunk when the reader asks for fewer bytes, one that ends early
	// with the data of the last chunk, and a wrong rune for a byte of 0xC0 or more.
	var letters []rune
	for r := rune(0xC0); r <= 0xFF; r++ {
		letters = append(letters, r)
	}
	want := map[string]int{}
	var services []string
	for i := range 700 {
		name := fmt.Sprintf("Svc%03d-%c%c%c", i, letters[i%len(letters)], letters[(i*7)%len(letters)], letters[(i*13)%len(letters)])
		want[name] = i % 5
		services = append(services, labService(name, fmt.Sprint(i%5)))
	}
	long := strings.Repeat("é", 6000)
	want["Long-"+long] = 1
	services = append(services, labService("Long-"+long, "1"))
	answer := okAnswer(labServices(labHost("h1", "0", services...)))
	if len(answer.body) < 20_000 {
		t.Fatalf("test bug: the body has only %d bytes", len(answer.body))
	}
	limits := testLimits()
	limits.MaxResponseBytes = 1 << 20
	got, err := newASTProbe(t, answer, answer).client(t, limits).ListServiceStates(ctx, "", nodesOf("h1"))
	if err != nil {
		t.Fatalf("ListServiceStates: %v", err)
	}
	if !reflect.DeepEqual(got.Hosts["h1"].Services, want) {
		have := got.Hosts["h1"].Services
		t.Fatalf("decoded %d services, want %d; first difference: %s", len(have), len(want), firstServiceDifference(have, want))
	}
}

func firstServiceDifference(have, want map[string]int) string {
	for name, status := range want {
		if got, found := have[name]; !found || got != status {
			if len(name) > 40 {
				name = name[:40] + "..."
			}
			return fmt.Sprintf("%q missing or with another status", name)
		}
	}
	return "an extra service"
}

func TestAstAnswer_ProblemBehindTheDecodedElement_IsStillFound(t *testing.T) {
	// The reply element is complete and valid, and something wrong follows it: an element with a
	// ReturnCode other than 0 (no data, ErrUnavailable) or text that is not well-formed (ErrProtocol).
	// The whole answer is checked, as when a separate pass ran over the body. Catches: a one-pass
	// decoder that stops checking at the end of the reply element.
	good := labCluster(labNode("h1", ""))
	cases := []struct {
		name string
		tail string
		want error
	}{
		{"return-code-behind", `<Extra ReturnCode="2"/>`, cucm.ErrUnavailable},
		{"error-code-behind", `<Extra ErrorCode="3"/>`, cucm.ErrProtocol},
		{"unclosed-element-behind", `<broken`, cucm.ErrProtocol},
		{"mismatched-end-tag-behind", `<a></b>`, cucm.ErrProtocol},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			answer := okAnswer(good + c.tail)
			_, err := astServer(t, answer).client(t, testLimits()).ListNodes(ctx, "")
			onlyKind(t, err, c.want)
		})
	}
}
