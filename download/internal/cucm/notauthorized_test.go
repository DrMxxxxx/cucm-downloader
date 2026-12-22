package cucm_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

// A CUCM 15.0.1 test system answers a user without the role Standard SERVICEABILITY with a SOAP fault
// "<userid> is not authorized to access logcollectionservice2". The login itself worked, but the
// fault must map to ErrAuth, name the service and not the user id.

const (
	rolesHint   = "check the roles of the CUCM user"
	labFault    = testUser + " is not authorized to access logcollectionservice2"
	labDetail   = "not authorized to access logcollectionservice2, the CUCM user needs the role Standard SERVICEABILITY"
	accessError = "cucm: access rejected: "
)

// wantAccess is the exact error text for an operation and a detail.
func wantAccess(operation, detail string) string { return accessError + operation + ": " + detail }

const (
	astForbidden        = "status 403, the CUCM user needs the role Standard CCM Admin Users"
	logsForbidden       = "status 403, the CUCM user needs the roles Standard CCM Admin Users and Standard SERVICEABILITY"
	unauthorizedDetail  = "status 401, user name or password rejected"
	operationServiceInf = "getServiceInfoRequest"
)

// forbiddenText is the exact detail of a 403 per operation: AST needs Standard CCM Admin
// Users, a 403 of the log collection API names both roles.
var forbiddenText = map[string]string{
	"GetClusterInfoList":  astForbidden,
	operationServiceInf:   astForbidden,
	"listNodeServiceLogs": logsForbidden,
	"selectLogFiles":      logsForbidden,
	"GetOneFile":          logsForbidden,
}

// authOperations is operations() plus the service states call, the second AST operation.
func authOperations() []operation {
	return append(operations(), operation{operationServiceInf, func(c *cucm.Client) error {
		_, err := c.ListServiceStates(ctx, "", []cucm.Node{{Name: "cucm1", Usage: "Publisher"}})
		return err
	}})
}

func TestNotAuthorized_LabFault_IsErrAuthWithTheExactTextOnEveryOperation(t *testing.T) {
	// Catches: the real-run defect (the fault mapped to ErrProtocol "unexpected response", so every
	// listing logged "listing failed"), a detail without the service or without the hint about the
	// roles, and the user id in the error.
	for _, op := range authOperations() {
		t.Run(op.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			fake.FailNext(op.name, cucmfake.Failure{SOAPFault: labFault})
			err := op.call(fakeClient(t, fake))
			onlyKind(t, err, cucm.ErrAuth)
			if got, want := err.Error(), wantAccess(op.name, labDetail); got != want {
				t.Fatalf("error = %q, want %q", got, want)
			}
			if requests := fake.Requests(op.name); requests != 1 {
				t.Fatalf("%d requests, want 1 (no hidden retry)", requests)
			}
		})
	}
}

func TestNotAuthorized_StatusCodes_FaultWinsOverThrottleNotReadyAndGoneButNotOverStatus401(t *testing.T) {
	// Catches: the new case placed below the 503 throttle, the 404 not-ready, the 502/504 and the
	// plain-fault cases (a missing right would then be retried as a node problem), a fault that is
	// only honoured with status 500, and a 401 that loses its own detail.
	cases := []struct {
		name   string
		status int
		detail string
	}{
		{"500", http.StatusInternalServerError, labDetail},
		{"400", http.StatusBadRequest, labDetail},
		{"404", http.StatusNotFound, labDetail},
		{"502", http.StatusBadGateway, labDetail},
		{"503", http.StatusServiceUnavailable, labDetail},
		{"504", http.StatusGatewayTimeout, labDetail},
		{"401", http.StatusUnauthorized, unauthorizedDetail},
	}
	for _, op := range authOperations() {
		for _, c := range cases {
			t.Run(op.name+"/"+c.name, func(t *testing.T) {
				fake := cucmfake.New(t, scenario(t))
				fake.FailNext(op.name, cucmfake.Failure{Status: c.status, SOAPFault: labFault})
				err := op.call(fakeClient(t, fake))
				onlyKind(t, err, cucm.ErrAuth)
				if got, want := err.Error(), wantAccess(op.name, c.detail); got != want {
					t.Fatalf("error = %q, want %q", got, want)
				}
			})
		}
	}
}

func TestNotAuthorized_Status403_NamesTheRolesOfTheOperationWithOneRequest(t *testing.T) {
	// Catches: a 403 on the getServiceInfoRequest AST operation that gets the log collection text
	// (isASTOperation without operationServiceInfo or operationClusterInfo), the singular and
	// plural role texts swapped, a 403 that is treated like a 401, a hidden retry, and a fault in
	// the body that wins over the status.
	for _, op := range authOperations() {
		want, ok := forbiddenText[op.name]
		if !ok {
			t.Fatalf("no expected 403 text for %s", op.name)
		}
		for _, body := range []string{"", labFault} {
			t.Run(op.name+"/fault="+strings.ReplaceAll(body, " ", "_"), func(t *testing.T) {
				fake := cucmfake.New(t, scenario(t))
				fake.FailNext(op.name, cucmfake.Failure{Status: http.StatusForbidden, SOAPFault: body})
				err := op.call(fakeClient(t, fake))
				onlyKind(t, err, cucm.ErrAuth)
				if got := err.Error(); got != wantAccess(op.name, want) {
					t.Fatalf("error = %q, want %q", got, wantAccess(op.name, want))
				}
				if requests := fake.Requests(op.name); requests != 1 {
					t.Fatalf("%d requests, want 1", requests)
				}
			})
		}
	}
}

func TestNotAuthorized_Status401_NamesTheLoginOnEveryOperationWithoutBody(t *testing.T) {
	// Catches: a 401 without a fault body that loses the login hint, a 401 that gets a role text
	// (forbiddenHint used for 401), and a hidden retry.
	for _, op := range authOperations() {
		t.Run(op.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			fake.FailNext(op.name, cucmfake.Failure{Status: http.StatusUnauthorized})
			err := op.call(fakeClient(t, fake))
			onlyKind(t, err, cucm.ErrAuth)
			if got, want := err.Error(), wantAccess(op.name, unauthorizedDetail); got != want {
				t.Fatalf("error = %q, want %q", got, want)
			}
			if requests := fake.Requests(op.name); requests != 1 {
				t.Fatalf("%d requests, want 1", requests)
			}
		})
	}
}

func TestNotAuthorized_FaultWithOtherKnownWords_StillErrAuth(t *testing.T) {
	// Catches: the fault checked after the throttle words, the not-ready words or the gone words of
	// GetOneFile. Each fault carries the phrase and one word of another class.
	const path = sdlOnePath
	const tail = testUser + " is not authorized to access svc"
	const detail = "not authorized to access svc, " + rolesHint
	cases := []struct {
		name      string
		operation string
		fault     string
	}{
		{"throttle-word", "selectLogFiles", "Throttling: " + tail},
		{"too-many-requests", "listNodeServiceLogs", "too many requests, " + tail},
		{"allowed-rate", "selectLogFiles", "Exceeded allowed rate: " + tail},
		{"initializer-error", "listNodeServiceLogs", "java.lang.ExceptionInInitializerError " + tail},
		{"logcollectionservice-102", "selectLogFiles", "logcollectionservice -102 " + tail},
		{"gone-fault-naming-the-path", "GetOneFile", "FileName " + path + " do not exist; " + tail},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			fake.FailNext(c.operation, cucmfake.Failure{SOAPFault: c.fault})
			var err error
			client := fakeClient(t, fake)
			switch c.operation {
			case "GetOneFile":
				_, err = client.GetOneFile(ctx, publisherNode, path)
			case "selectLogFiles":
				_, err = client.SelectLogFiles(ctx, publisherNode, serviceCM, nil)
			default:
				_, err = client.ListServiceLogs(ctx, publisherNode, nil)
			}
			onlyKind(t, err, cucm.ErrAuth)
			if got, want := err.Error(), wantAccess(c.operation, detail); got != want {
				t.Fatalf("error = %q, want %q", got, want)
			}
		})
	}
}

func TestNotAuthorized_ServiceWord_IsFirstWordAfterThePhraseLowerCasedAndTrimmed(t *testing.T) {
	// Catches: a service taken from the wrong place (the whole rest of the fault, the user id, the
	// last word), a case-sensitive phrase, a service that keeps the case of the fault, trailing
	// punctuation in the service, punctuation inside the word that is trimmed away, no word at all
	// that crashes, and a user id with odd lower-casing that shifts the byte offsets (the dotted
	// capital I becomes two runes).
	const svcDetail = "not authorized to access svc, " + rolesHint
	cases := []struct {
		name   string
		fault  string
		detail string
	}{
		{"upper-case-fault", "AXL-USER IS NOT AUTHORIZED TO ACCESS LOGCOLLECTIONSERVICE2", labDetail},
		{"mixed-case-phrase", "bob Is Not Authorized To Access LogCollectionService2", labDetail},
		{"more-words-after-the-service", "bob is not authorized to access svc and more words", svcDetail},
		{"newline-after-the-service", "bob is not authorized to access svc\nsecond line", svcDetail},
		{"extra-spaces-before-the-service", "bob is not authorized to access    svc", svcDetail},
		{"dot", "bob is not authorized to access svc.", svcDetail},
		{"comma", "bob is not authorized to access svc, sorry", svcDetail},
		{"semicolon", "bob is not authorized to access svc;", svcDetail},
		{"colon", "bob is not authorized to access svc:", svcDetail},
		{"exclamation", "bob is not authorized to access svc!", svcDetail},
		{"question", "bob is not authorized to access svc?", svcDetail},
		{"apostrophe", "bob is not authorized to access svc'", svcDetail},
		{"double-quote", `bob is not authorized to access svc"`, svcDetail},
		{"several-trailing-marks", `bob is not authorized to access svc.',;"`, svcDetail},
		{"inner-dot-and-slash-stay", "bob is not authorized to access a.b/c.", "not authorized to access a.b/c, " + rolesHint},
		{"no-word-after-the-phrase", "bob is not authorized to access", "not authorized to access, " + rolesHint},
		{"only-punctuation-after-the-phrase", "bob is not authorized to access ...", "not authorized to access, " + rolesHint},
		{"lab-service-with-a-dot", "bob is not authorized to access logcollectionservice2.", labDetail},
		{"lab-service-upper-case-with-exclamation", "bob is not authorized to access LogCollectionService2!", labDetail},
		{"lab-service-with-a-comma", "bob is not authorized to access logcollectionservice2,", labDetail},
		{"lab-service-cut-by-the-limit-is-not-the-lab-service", "bob is not authorized to access logcollectionservice2" + strings.Repeat("x", 70), "not authorized to access logcollectionservice2" + strings.Repeat("x", 64-len("logcollectionservice2")) + ", " + rolesHint},
		{"lab-service-as-a-prefix-only", "bob is not authorized to access logcollectionservice2x", "not authorized to access logcollectionservice2x, " + rolesHint},
		{"dotted-capital-i-in-the-user-id", "İİİ is not authorized to access SVC", svcDetail},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			fake.FailNext("selectLogFiles", cucmfake.Failure{SOAPFault: c.fault})
			_, err := fakeClient(t, fake).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
			onlyKind(t, err, cucm.ErrAuth)
			if got, want := err.Error(), wantAccess("selectLogFiles", c.detail); got != want {
				t.Fatalf("error = %q, want %q", got, want)
			}
		})
	}
}

func TestNotAuthorized_LongServiceWord_IsCutAtSixtyFourRunesNeverInsideARune(t *testing.T) {
	// Catches: no cap (a long word in a log line), a cap by bytes (a multi-byte word would shrink to
	// half), an off-by-one at 63, 64 and 65, a cut inside a multi-byte rune (invalid UTF-8), and
	// the cap applied before the punctuation is trimmed (64 letters plus a dot must keep 64).
	cases := []struct {
		name  string
		unit  string
		count int
		tail  string
		kept  int
	}{
		{"ascii-63", "a", 63, "", 63},
		{"ascii-64", "a", 64, "", 64},
		{"ascii-65", "a", 65, "", 64},
		{"ascii-64-then-dot", "a", 64, ".", 64},
		{"ascii-65-then-dot", "a", 65, ".", 64},
		{"two-byte-runes-64", "ä", 64, "", 64},
		{"two-byte-runes-65", "ä", 65, "", 64},
		{"four-byte-runes-65", "\U0001F600", 65, "", 64},
		{"ascii-150", "a", 150, "", 64},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			fake.FailNext("listNodeServiceLogs", cucmfake.Failure{SOAPFault: "bob is not authorized to access " + strings.Repeat(c.unit, c.count) + c.tail})
			_, err := fakeClient(t, fake).ListServiceLogs(ctx, publisherNode, nil)
			onlyKind(t, err, cucm.ErrAuth)
			want := wantAccess("listNodeServiceLogs", "not authorized to access "+strings.Repeat(c.unit, c.kept)+", "+rolesHint)
			if got := err.Error(); got != want {
				t.Fatalf("error = %q, want %q", got, want)
			}
			if !utf8.ValidString(err.Error()) {
				t.Fatalf("the error is not valid UTF-8: %q", err.Error())
			}
		})
	}
}

func TestNotAuthorized_OtherFaultWordings_StayProtocolErrors(t *testing.T) {
	// Catches: a match that is too broad (any "not authorized" or "unauthorized" would turn an
	// unknown fault into a 15 minute pause of the cluster), and a match that ignores the words
	// "is" and "to access" of the documented phrase.
	cases := []struct {
		name  string
		fault string
	}{
		{"only-not-authorized", testUser + " is not authorized"},
		{"without-is", testUser + " not authorized to access logcollectionservice2"},
		{"without-to-access", testUser + " is not authorized for logcollectionservice2"},
		{"unauthorized-one-word", testUser + " is unauthorized to access logcollectionservice2"},
		{"british-spelling", testUser + " is not authorised to access logcollectionservice2"},
		{"words-in-another-order", "access to logcollectionservice2 is not authorized"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := cucmfake.New(t, scenario(t))
			fake.FailNext("selectLogFiles", cucmfake.Failure{SOAPFault: c.fault})
			_, err := fakeClient(t, fake).SelectLogFiles(ctx, publisherNode, serviceCM, nil)
			// onlyKind is not used: a protocol error holds the fault, and with it the user id.
			if !isProtocolOnly(err) {
				t.Fatalf("err = %v, want only ErrProtocol", err)
			}
		})
	}
}

// isProtocolOnly says whether err wraps ErrProtocol and none of the other errors of the package.
func isProtocolOnly(err error) bool {
	for _, kind := range allErrors {
		if (kind == cucm.ErrProtocol) != errors.Is(err, kind) {
			return false
		}
	}
	return true
}

func TestNotAuthorized_Fake_LogCollectionDeniedAnswersTheLabFaultToBothLogCollectionCalls(t *testing.T) {
	// Catches: the scenario flag that is not honoured by one of the two calls, the wrong error
	// class through a real client round trip, the user id of the scenario in the error, and a
	// hidden retry.
	s := scenario(t)
	s.LogCollectionDenied = true
	fake := cucmfake.New(t, s)
	client := fakeClient(t, fake)

	_, err := client.ListServiceLogs(ctx, publisherNode, nil)
	onlyKind(t, err, cucm.ErrAuth)
	if got, want := err.Error(), wantAccess("listNodeServiceLogs", labDetail); got != want {
		t.Fatalf("ListServiceLogs error = %q, want %q", got, want)
	}
	_, err = client.SelectLogFiles(ctx, publisherNode, serviceCM, nil)
	onlyKind(t, err, cucm.ErrAuth)
	if got, want := err.Error(), wantAccess("selectLogFiles", labDetail); got != want {
		t.Fatalf("SelectLogFiles error = %q, want %q", got, want)
	}
	if a, b := fake.Requests("listNodeServiceLogs"), fake.Requests("selectLogFiles"); a != 1 || b != 1 {
		t.Fatalf("requests = %d and %d, want 1 and 1", a, b)
	}
}

func TestNotAuthorized_Fake_LogCollectionDeniedLeavesAstAndGetOneFileWorking(t *testing.T) {
	// Catches: a denial that is applied to every operation (AST needs another role and still works
	// on a test system; the file download goes through the other service).
	s := scenario(t)
	s.LogCollectionDenied = true
	fake := cucmfake.New(t, s)
	client := fakeClient(t, fake)

	nodes, err := client.ListNodes(ctx, "")
	if err != nil || len(nodes) != 2 || nodes[0].Name != "cucm1" || nodes[1].Name != "cucm2" {
		t.Fatalf("ListNodes = %+v, %v; want the two nodes", nodes, err)
	}
	if _, err := client.ListServiceStates(ctx, "", nodes); err != nil {
		t.Fatalf("ListServiceStates = %v, want success", err)
	}
	if got := fake.Requests("getServiceInfoRequest"); got != 1 {
		t.Fatalf("%d getServiceInfoRequest requests, want 1", got)
	}
	stream, err := client.GetOneFile(ctx, publisherNode, sdlOnePath)
	if err != nil {
		t.Fatalf("GetOneFile = %v, want the file", err)
	}
	got, err := readAll(t, stream)
	if err != nil || string(got) != string(gzipped(t, "first\n")) {
		t.Fatalf("GetOneFile returned %d bytes, err %v; want the file", len(got), err)
	}
}

func TestNotAuthorized_Fake_DeniedIsOffByDefault(t *testing.T) {
	// Catches: a fake that denies without the flag.
	fake := cucmfake.New(t, scenario(t))
	if _, err := fakeClient(t, fake).ListServiceLogs(ctx, publisherNode, nil); err != nil {
		t.Fatalf("ListServiceLogs = %v, want success", err)
	}
}
