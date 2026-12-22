package cucmfake_test

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

// fileNamePattern picks the name of each listed file. The Node name is empty and does not match.
var fileNamePattern = regexp.MustCompile(`<ns1:name>([^<]+)</ns1:name>`)

// recorder is a testing.TB that records errors and fatal errors instead of failing the test, so that
// a test can check what the fake reports to its test. Fatalf ends the calling goroutine, as the real
// one does.
type recorder struct {
	testing.TB
	mu     sync.Mutex
	errors []string
	fatals []string
}

func (r *recorder) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append(r.errors, strings.TrimSpace(fmt.Sprintf(format, args...)))
}

func (r *recorder) Fatalf(format string, args ...any) {
	r.mu.Lock()
	r.fatals = append(r.fatals, fmt.Sprintf(format, args...))
	r.mu.Unlock()
	runtime.Goexit()
}

func (r *recorder) recordedErrors() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.errors)
}

// day is the day of every Modified time in these tests, 2026-11-06 GMT.
func day(hour, minute, second int) time.Time {
	return time.Date(2026, 11, 6, hour, minute, second, 0, time.UTC)
}

func windowFile(name string, modified time.Time) cucmfake.File {
	return cucmfake.File{Service: "Svc", Name: name, AbsolutePath: "/var/log/active/x/" + name,
		ModifiedDate: "raw text that is never parsed", Modified: modified, Content: []byte(name)}
}

// windowRequest is a selectLogFiles request with the criteria in the right order. An empty text
// leaves the element empty, as the client does for a request without window.
func windowRequest(toDate, fromDate string) string {
	var b strings.Builder
	b.WriteString(`<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" xmlns:ns="urn:x"><soapenv:Header/><soapenv:Body>` +
		`<ns:selectLogFiles><ns:FileSelectionCriteria>`)
	for _, name := range wsdlOrder {
		switch name {
		case "ServiceLogs":
			b.WriteString(`<ns:ServiceLogs><ns:item>Svc</ns:item></ns:ServiceLogs>`)
		case "ToDate":
			b.WriteString("<ns:ToDate>" + toDate + "</ns:ToDate>")
		case "FromDate":
			b.WriteString("<ns:FromDate>" + fromDate + "</ns:FromDate>")
		default:
			b.WriteString("<ns:" + name + "></ns:" + name + ">")
		}
	}
	b.WriteString(`</ns:FileSelectionCriteria></ns:selectLogFiles></soapenv:Body></soapenv:Envelope>`)
	return b.String()
}

// listed asks the fake for the files of a window and returns the names it lists, in order.
func listed(t *testing.T, fake *cucmfake.Server, toDate, fromDate string) []string {
	t.Helper()
	a := post(t, fake, logPath, windowRequest(toDate, fromDate))
	if a.status != http.StatusOK {
		t.Fatalf("status = %d for From %q To %q, want 200:\n%s", a.status, fromDate, toDate, a.body)
	}
	var names []string
	for _, match := range fileNamePattern.FindAllStringSubmatch(firstPart(t, a), -1) {
		names = append(names, match[1])
	}
	return names
}

func assertNames(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("listed %q, want %q", got, want)
	}
}

func TestSelectLogFiles_WithoutDates_ListsEveryFileAlsoOneWithoutModifiedTime(t *testing.T) {
	// Catches: a filter that also applies to a request without dates (a client that sends no window
	// for a full listing would get nothing), and a zero Modified that is dropped from a full listing.
	fake := newFake(t, windowFile("zero.log", time.Time{}), windowFile("old.log", day(1, 0, 0)), windowFile("new.log", day(23, 0, 0)))
	assertNames(t, listed(t, fake, "", ""), []string{"zero.log", "old.log", "new.log"})
}

func TestSelectLogFiles_FromDate_IncludesTheStartOfItsMinuteAndExcludesOneSecondBefore(t *testing.T) {
	// Catches: From treated as exclusive (the file at 12:00:00 lost) or rounded down to an earlier
	// minute (the file at 11:59:59 listed). From 12:00 PM is 12:00:00 GMT.
	fake := newFake(t, windowFile("before.log", day(11, 59, 59)), windowFile("edge.log", day(12, 0, 0)),
		windowFile("after.log", day(12, 0, 1)))
	assertNames(t, listed(t, fake, "11/06/26 01:00 PM", "11/06/26 12:00 PM"), []string{"edge.log", "after.log"})
}

func TestSelectLogFiles_ToDate_IncludesTheStartOfItsMinuteAndExcludesThirtySecondsAfter(t *testing.T) {
	// Catches: To treated as exclusive (the file at 12:30:00 lost), To rounded up to the end of its
	// minute (the file at 12:30:30 listed; the 10-minute overlap of the client must cover those
	// seconds) and a file one second before To that is dropped. To 12:30 PM is 12:30:00 GMT.
	fake := newFake(t, windowFile("early.log", day(12, 29, 59)), windowFile("edge.log", day(12, 30, 0)),
		windowFile("late.log", day(12, 30, 30)))
	assertNames(t, listed(t, fake, "11/06/26 12:30 PM", "11/06/26 12:00 PM"), []string{"early.log", "edge.log"})
}

func TestSelectLogFiles_FromAfterTo_ListsNoFile(t *testing.T) {
	// Catches: a fake that swaps the bounds or ignores an inverted window. A file at 12:15 lies
	// between the two dates but the window From 12:30 To 12:00 is empty.
	fake := newFake(t, windowFile("between.log", day(12, 15, 0)), windowFile("at-from.log", day(12, 30, 0)),
		windowFile("at-to.log", day(12, 0, 0)))
	assertNames(t, listed(t, fake, "11/06/26 12:00 PM", "11/06/26 12:30 PM"), nil)
}

func TestSelectLogFiles_FileWithoutModifiedTime_IsOutsideEveryWindow(t *testing.T) {
	// Catches: a zero Modified (year 1) that counts as inside a window with an old From, and a
	// zero Modified that is treated as "no information, list it".
	fake := newFake(t, windowFile("zero.log", time.Time{}), windowFile("real.log", day(12, 0, 0)))
	assertNames(t, listed(t, fake, "12/31/68 11:59 PM", "01/01/00 12:00 AM"), []string{"real.log"})
}

// zoneChildMarker tells the test binary that it is the child process whose local zone is UTC+3.
const zoneChildMarker = "CUCMFAKE_TEST_ZONE_CHILD"

// zoneUTCPlusThree is the zone of the child process. Go reads TZ as a zoneinfo name only, never as a
// POSIX string, and Etc/GMT-3 is UTC+3 (the sign of the Etc/GMT zones is inverted). The tzdata
// import above makes the name known where the system has no zoneinfo.
const zoneUTCPlusThree = "Etc/GMT-3"

func TestSelectLogFiles_Dates_AreReadAsTwelveHourClockInGMT(t *testing.T) {
	// Catches: AM and PM mixed up (12:00 AM is midnight, 12:00 PM is noon, 01:00 PM is 13:00), and
	// dates read in the local zone of the test process instead of GMT. A test must never assign
	// time.Local: other goroutines of the process read it (a data race with a connection of an
	// earlier test). So the check runs in a child process of the test binary whose TZ is UTC+3, and
	// a fake that parses with time.Local would shift every window by 3 hours there.
	if os.Getenv(zoneChildMarker) != "1" {
		name := "^" + t.Name() + "$"
		command := exec.Command(os.Args[0], "-test.run="+name, "-test.count=1", "-test.v")
		command.Env = append(os.Environ(), zoneChildMarker+"=1", "TZ="+zoneUTCPlusThree)
		output, err := command.CombinedOutput()
		if err != nil || !bytes.Contains(output, []byte("--- PASS: "+t.Name())) {
			t.Fatalf("child test process: err=%v\n%s", err, output)
		}
		return
	}
	if _, offset := time.Now().In(time.Local).Zone(); offset != 3*60*60 {
		t.Fatalf("environment: local zone offset in the child = %d seconds, want 10800 (TZ=%s not applied)", offset, zoneUTCPlusThree)
	}
	fake := newFake(t, windowFile("midnight.log", day(0, 0, 0)), windowFile("noon.log", day(12, 0, 0)),
		windowFile("one-pm.log", day(13, 0, 0)), windowFile("nine.log", day(9, 0, 0)))
	cases := []struct {
		name     string
		to, from string
		want     []string
	}{
		{"noon-only", "11/06/26 12:00 PM", "11/06/26 12:00 PM", []string{"noon.log"}},
		{"midnight-only", "11/06/26 12:00 AM", "11/06/26 12:00 AM", []string{"midnight.log"}},
		{"one-pm-only", "11/06/26 01:00 PM", "11/06/26 01:00 PM", []string{"one-pm.log"}},
		{"nine-gmt-not-noon-local", "11/06/26 09:00 AM", "11/06/26 09:00 AM", []string{"nine.log"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assertNames(t, listed(t, fake, c.to, c.from), c.want)
		})
	}
}

func TestSelectLogFiles_OneDateOnly_AnswersTheFaultAndFailsTheTest(t *testing.T) {
	// Catches: a request with only one bound that is answered as if the other were open (a client
	// bug that would pass unnoticed), and a fault that does not fail the test.
	cases := []struct {
		name     string
		to, from string
	}{
		{"only-from", "", "11/06/26 12:00 PM"},
		{"only-to", "11/06/26 12:00 PM", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := &recorder{TB: t}
			fake := newFake2(rec, windowFile("a.log", day(12, 0, 0)))
			a := post(t, fake, logPath, windowRequest(c.to, c.from))
			if a.status != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500", a.status)
			}
			if text := faultstring(t, firstPart(t, a)); !strings.HasPrefix(text, "cucmfake: invalid selectLogFiles date: ") {
				t.Errorf("faultstring = %q, want the invalid date text", text)
			}
			if errs := rec.recordedErrors(); len(errs) != 1 || !strings.HasPrefix(errs[0], "cucmfake: ") {
				t.Errorf("errors reported to the test = %q, want exactly one from the fake", errs)
			}
		})
	}
}

func TestSelectLogFiles_UnparsableDate_AnswersTheFaultAndFailsTheTest(t *testing.T) {
	// Catches: a lenient parser that accepts a date in the wrong layout (ISO, 24-hour clock, no
	// AM/PM, month 13, a four-digit year, seconds) and so hides a client that formats dates wrongly.
	cases := []struct {
		name string
		date string
	}{
		{"iso", "2026-11-06 12:00"},
		{"24-hour-without-marker", "11/06/26 12:00"},
		{"month-13", "13/06/26 12:00 PM"},
		{"four-digit-year", "11/06/2026 12:00 PM"},
		{"with-seconds", "11/06/26 12:00:00 PM"},
		{"text", "yesterday"},
	}
	good := "11/06/26 12:00 PM"
	for _, c := range cases {
		for _, which := range []string{"from", "to"} {
			t.Run(c.name+"-in-"+which, func(t *testing.T) {
				rec := &recorder{TB: t}
				fake := newFake2(rec, windowFile("a.log", day(12, 0, 0)))
				to, from := good, c.date
				if which == "to" {
					to, from = c.date, good
				}
				a := post(t, fake, logPath, windowRequest(to, from))
				if a.status != http.StatusInternalServerError {
					t.Fatalf("status = %d for %q, want 500", a.status, c.date)
				}
				if errs := rec.recordedErrors(); len(errs) != 1 {
					t.Errorf("errors reported to the test = %q, want exactly one", errs)
				}
			})
		}
	}
}

// newFake2 is newFake with the testing.TB of the caller's choice.
func newFake2(t testing.TB, files ...cucmfake.File) *cucmfake.Server {
	t.Helper()
	return cucmfake.New(t, cucmfake.Scenario{
		Username: user, Password: password,
		Nodes:       []cucmfake.Node{{Name: "n1", Usage: "Publisher"}},
		ServiceLogs: []string{"Svc"},
		Files:       files,
	})
}

// freePort returns a TCP port on 127.0.0.1 that was free a moment ago.
func freePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func TestNewAt_GivenAddress_ServesOnThatPort(t *testing.T) {
	// Catches: a NewAt that ignores the address and listens on a free port (a Subscriber could not
	// share the SOAP port of the cluster), and a server that does not answer on it.
	port := freePort(t)
	fake := cucmfake.NewAt(t, cucmfake.Scenario{
		Username: user, Password: password, ServiceLogs: []string{"Svc"},
		Nodes: []cucmfake.Node{{Name: "n1", Usage: "Publisher"}}, Files: []cucmfake.File{windowFile("a.log", day(12, 0, 0))},
	}, "127.0.0.1:"+strconv.Itoa(port))
	if fake.Port() != port {
		t.Fatalf("Port() = %d, want %d", fake.Port(), port)
	}
	if want := "https://127.0.0.1:" + strconv.Itoa(port); fake.URL() != want {
		t.Fatalf("URL() = %q, want %q", fake.URL(), want)
	}
	assertNames(t, listed(t, fake, "", ""), []string{"a.log"})
}

func TestNewAt_AddressInUse_FailsTheTest(t *testing.T) {
	// Catches: a listen error that is ignored (the test would talk to a nil or wrong server) instead
	// of failing the test with the address in the message.
	holder, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	address := holder.Addr().String()
	rec := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		cucmfake.NewAt(rec, cucmfake.Scenario{}, address)
	}()
	<-done
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.fatals) != 1 || !strings.Contains(rec.fatals[0], address) {
		t.Fatalf("fatal errors = %q, want one that names %s", rec.fatals, address)
	}
}
