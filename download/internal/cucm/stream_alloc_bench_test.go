package cucm_test

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

// The memory that a large answer costs. The answers are built by the test, are
// served from memory, and have the size of a busy node: a listing of 40000 files (about 7.6 MB of
// SOAP) and a service answer of 20 hosts with 1500 services each (about 2.5 MB of iso-8859-1 AST).
// The numbers of the benchmarks are in the report of the test run. The same file runs against both
// versions, because it uses the public client only.

const (
	benchFiles    = 40_000
	benchHosts    = 20
	benchServices = 1500
)

func bigSoapAnswer(multipart bool) string {
	var inner strings.Builder
	for i := range benchFiles {
		fmt.Fprintf(&inner, "<File><name>file-%06d.txt.gz</name><absolutepath>/var/log/active/cm/trace/ccm/sdl/file-%06d.txt.gz</absolutepath>"+
			"<filesize>%d</filesize><modifiedDate>Fri Nov 06 12:00:01 CET 2026</modifiedDate></File>", i, i, 1000+i)
	}
	if multipart {
		return xopBody(inner.String())
	}
	return soapOpen + inner.String() + soapClose
}

func bigAstAnswer() (astAnswer, []cucm.Node) {
	var hosts []string
	var nodes []string
	for h := range benchHosts {
		host := fmt.Sprintf("host%02d", h)
		nodes = append(nodes, host)
		var services []string
		for s := range benchServices {
			services = append(services, labService(fmt.Sprintf("Cisco Service éü %04d", s), fmt.Sprint(s%2)))
		}
		hosts = append(hosts, labHost(host, "0", services...))
	}
	return okAnswer(labServices(hosts...)), nodesOf(nodes...)
}

// astServer answers every AST query with the answer.
func astServer(tb testing.TB, answer astAnswer) *probeServer {
	tb.Helper()
	return newProbeServer(tb, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		w.Header().Set("Content-Type", answer.contentType)
		w.WriteHeader(answer.status)
		_, _ = w.Write(answer.body)
	})
}

const benchTimeout = 2 * time.Minute

// benchLimits lets the very large answers through. Parsing them under -race on a slow, shared runner
// can take longer than the 5 s of testLimits. These tests and benchmarks measure allocations, not
// time, so no timeout may fire by accident.
func benchLimits() cucm.Limits {
	limits := testLimits()
	limits.ConnectTimeout = benchTimeout
	limits.HeaderTimeout = benchTimeout
	limits.RequestTimeout = benchTimeout
	limits.StallTimeout = benchTimeout
	limits.MaxResponseBytes = 64 << 20
	return limits
}

func BenchmarkSelectLogFiles_LargePlainAnswer(b *testing.B) {
	benchSelectLogFiles(b, "text/xml; charset=utf-8", bigSoapAnswer(false))
}

func BenchmarkSelectLogFiles_LargeMultipartAnswer(b *testing.B) {
	benchSelectLogFiles(b, xopType, bigSoapAnswer(true))
}

func benchSelectLogFiles(b *testing.B, contentType, body string) {
	b.Helper()
	server := newProbeServer(b, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
		writeRaw(w, http.StatusOK, contentType, body)
	})
	client := server.client(b, benchLimits())
	files, err := client.SelectLogFiles(context.Background(), publisherNode, serviceCM, nil)
	if err != nil || len(files) != benchFiles {
		b.Fatalf("SelectLogFiles = %d files, %v; want %d", len(files), err, benchFiles)
	}
	b.Logf("answer of %d bytes, %d files", len(body), len(files))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := client.SelectLogFiles(context.Background(), publisherNode, serviceCM, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkListServiceStates_LargeLatin1Answer(b *testing.B) {
	answer, nodes := bigAstAnswer()
	client := astServer(b, answer).client(b, benchLimits())
	states, err := client.ListServiceStates(context.Background(), "", nodes)
	if err != nil || len(states.Hosts) != benchHosts {
		b.Fatalf("ListServiceStates = %d hosts, %v; want %d", len(states.Hosts), err, benchHosts)
	}
	b.Logf("answer of %d bytes, %d hosts", len(answer.body), len(states.Hosts))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := client.ListServiceStates(context.Background(), "", nodes); err != nil {
			b.Fatal(err)
		}
	}
}

// bytesAllocatedBy returns the bytes the process allocated while f ran. The in-process server is part
// of the number, in both versions.
func bytesAllocatedBy(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// allocationBudget is the number of times the answer size that one call may allocate in the whole
// process, the in-process TLS server included. Measured with -race: the streaming version needs 10.6
// times for SOAP (plain and multipart) and 11.9 times for AST, the version that read the body first
// needed 14.7 (plain SOAP), 19.8 (multipart SOAP) and 24.8 (AST). The budgets lie between the two.
const (
	soapAllocationBudget = 12.5
	astAllocationBudget  = 16.0
)

func TestLargeAnswers_AllocatedBytes_StayBelowTheBudgetOfTheStreamingReader(t *testing.T) {
	// One call of each kind after a first call that warms the connection up. The result of the call is
	// checked, so the number belongs to a call that worked. Catches: a return to reading the whole body
	// and the envelope into memory before parsing (SOAP plain 14.7, multipart 19.8, AST 24.8 times the
	// answer), a decoder that copies the answer once more, and a latin-1 conversion that buffers the
	// whole body.
	for _, c := range []struct {
		name        string
		contentType string
		body        string
	}{
		{"plain-soap", "text/xml; charset=utf-8", bigSoapAnswer(false)},
		{"multipart-soap", xopType, bigSoapAnswer(true)},
	} {
		t.Run(c.name, func(t *testing.T) {
			server := newProbeServer(t, func(w http.ResponseWriter, _ *http.Request, _ int, _ []byte) {
				writeRaw(w, http.StatusOK, c.contentType, c.body)
			})
			client := server.client(t, benchLimits())
			if _, err := client.SelectLogFiles(ctx, publisherNode, serviceCM, nil); err != nil {
				t.Fatal(err)
			}
			var files []cucm.RemoteFile
			allocated := bytesAllocatedBy(func() {
				var err error
				files, err = client.SelectLogFiles(ctx, publisherNode, serviceCM, nil)
				if err != nil {
					t.Error(err)
				}
			})
			ratio := float64(allocated) / float64(len(c.body))
			t.Logf("answer %d bytes, %d files, allocated %d bytes (%.2f times the answer)", len(c.body), len(files), allocated, ratio)
			if len(files) != benchFiles {
				t.Fatalf("%d files, want %d", len(files), benchFiles)
			}
			if ratio > soapAllocationBudget {
				t.Fatalf("allocated %.2f times the answer, budget %.1f", ratio, soapAllocationBudget)
			}
		})
	}
	t.Run("ast-latin-1", func(t *testing.T) {
		answer, nodes := bigAstAnswer()
		client := astServer(t, answer).client(t, benchLimits())
		if _, err := client.ListServiceStates(ctx, "", nodes); err != nil {
			t.Fatal(err)
		}
		var states cucm.ServiceStates
		allocated := bytesAllocatedBy(func() {
			var err error
			states, err = client.ListServiceStates(ctx, "", nodes)
			if err != nil {
				t.Error(err)
			}
		})
		ratio := float64(allocated) / float64(len(answer.body))
		t.Logf("answer %d bytes, %d hosts, allocated %d bytes (%.2f times the answer)", len(answer.body), len(states.Hosts), allocated, ratio)
		if len(states.Hosts) != benchHosts || len(states.Hosts["host00"].Services) != benchServices {
			t.Fatalf("%d hosts, host00 with %d services; want %d and %d", len(states.Hosts), len(states.Hosts["host00"].Services), benchHosts, benchServices)
		}
		if ratio > astAllocationBudget {
			t.Fatalf("allocated %.2f times the answer, budget %.1f", ratio, astAllocationBudget)
		}
	})
}
