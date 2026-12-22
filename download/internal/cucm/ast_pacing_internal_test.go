package cucm

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

// The Client is wired to its pacer in ast. This is tested with a client whose transport is a function
// instead of a network, inside a synctest bubble, so that the order and the times of the requests
// are exact and no test sleeps for real.

// ignoreAnswer is the decode function of a call whose answer does not matter.
func ignoreAnswer(io.Reader) error { return nil }

const pacedBody = `<GetClusterInformationListReply ErrorCode="0"><NodeList>` +
	`<Node HostName="h1" FQDN="h1.example.com"/></NodeList></GetClusterInformationListReply>`

// timedTransport records when each request starts and how many run at once. A request lasts for
// duration, and a request whose gate is not nil also waits for the gate to be closed.
type timedTransport struct {
	mu          sync.Mutex
	base        time.Time
	duration    time.Duration
	gates       []chan struct{}
	starts      []time.Duration
	inFlight    int
	maxInFlight int
}

func (rt *timedTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	rt.mu.Lock()
	index := len(rt.starts)
	rt.starts = append(rt.starts, time.Since(rt.base))
	rt.inFlight++
	rt.maxInFlight = max(rt.maxInFlight, rt.inFlight)
	var gate chan struct{}
	if index < len(rt.gates) {
		gate = rt.gates[index]
	}
	rt.mu.Unlock()
	defer func() {
		rt.mu.Lock()
		rt.inFlight--
		rt.mu.Unlock()
	}()
	if gate != nil {
		select {
		case <-gate:
		case <-request.Context().Done():
			return nil, request.Context().Err()
		}
	}
	time.Sleep(rt.duration)
	return &http.Response{
		StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/xml;charset=ISO-8859-1"}},
		Body: io.NopCloser(strings.NewReader(pacedBody)), Request: request,
	}, nil
}

func (rt *timedTransport) snapshot() (starts []time.Duration, maxInFlight int) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return append([]time.Duration(nil), rt.starts...), rt.maxInFlight
}

func pacedClient(rt *timedTransport, interval time.Duration) *Client {
	limits := Limits{RequestTimeout: time.Hour, MaxResponseBytes: 1 << 20, ASTInterval: interval}
	return &Client{
		publisher: "h1", port: 443, limits: limits, http: &http.Client{Transport: rt}, pacer: newPacer(limits.ASTInterval),
	}
}

func TestAST_TwoRequests_StartOneIntervalApartCountedFromTheStartOfTheFirst(t *testing.T) {
	// Catches: AST requests that are not paced (they would start together), an interval that is
	// counted from the end of the first request (the second would start at 1.3 s), and a client that
	// ignores ASTInterval. The first request lasts 300 ms; both calls are made at 0.
	synctest.Test(t, func(t *testing.T) {
		rt := &timedTransport{base: time.Now(), duration: 300 * time.Millisecond}
		client := pacedClient(rt, time.Second)
		var group sync.WaitGroup
		for range 2 {
			group.Go(func() {
				if err := client.ast(context.Background(), "h1", operationClusterInfo, queryClusterInfo, ignoreAnswer); err != nil {
					t.Error(err)
				}
			})
		}
		group.Wait()
		starts, maxInFlight := rt.snapshot()
		if len(starts) != 2 || starts[0] != 0 || starts[1] != time.Second || maxInFlight != 1 {
			t.Fatalf("starts %v, at most %d at once; want [0s 1s] and 1", starts, maxInFlight)
		}
	})
}

func TestAST_SecondRequest_WaitsForTheEndOfTheFirstEvenAfterTheIntervalIsOver(t *testing.T) {
	// Catches: a slot that is released before the request is over (one request at a time). The
	// first request is held for 5 s, far beyond the 1 s interval. The second call must not start
	// before the first one has ended, and then starts at once, because the interval is long over.
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		rt := &timedTransport{base: time.Now(), gates: []chan struct{}{gate}}
		client := pacedClient(rt, time.Second)
		var group sync.WaitGroup
		for range 2 {
			group.Go(func() {
				if err := client.ast(context.Background(), "h1", operationClusterInfo, queryClusterInfo, ignoreAnswer); err != nil {
					t.Error(err)
				}
			})
			synctest.Wait()
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if starts, _ := rt.snapshot(); len(starts) != 1 {
			t.Fatalf("%d requests started while the first one was still running, want 1", len(starts))
		}
		close(gate)
		group.Wait()
		starts, maxInFlight := rt.snapshot()
		if len(starts) != 2 || starts[1] != 5*time.Second || maxInFlight != 1 {
			t.Fatalf("starts %v, at most %d at once; want the second at 5s and 1 at once", starts, maxInFlight)
		}
	})
}

func TestAST_CancelledWaiter_SendsNothingAndTheNextCallStillRuns(t *testing.T) {
	// Catches: a waiter that is cancelled but still sends its request, one whose cancellation is not
	// honoured while it waits for the first request, an error that is not the context's own (the
	// supervisor would count it as a network failure), and a slot that stays taken so that every
	// later AST call hangs.
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		rt := &timedTransport{base: time.Now(), gates: []chan struct{}{gate}}
		client := pacedClient(rt, time.Second)
		var first sync.WaitGroup
		first.Go(func() {
			if err := client.ast(context.Background(), "h1", operationClusterInfo, queryClusterInfo, ignoreAnswer); err != nil {
				t.Error(err)
			}
		})
		synctest.Wait()
		waiterCtx, cancel := context.WithCancel(context.Background())
		var waiterErr error
		var waiter sync.WaitGroup
		waiter.Go(func() {
			waiterErr = client.ast(waiterCtx, "h1", operationClusterInfo, queryClusterInfo, ignoreAnswer)
		})
		synctest.Wait()
		cancel()
		waiter.Wait()
		if !errors.Is(waiterErr, context.Canceled) || errors.Is(waiterErr, ErrUnavailable) {
			t.Fatalf("waiter error = %v, want context.Canceled only", waiterErr)
		}
		if starts, _ := rt.snapshot(); len(starts) != 1 {
			t.Fatalf("%d requests started, want only the first", len(starts))
		}
		close(gate)
		first.Wait()
		if err := client.ast(context.Background(), "h1", operationClusterInfo, queryClusterInfo, ignoreAnswer); err != nil {
			t.Fatalf("a call after the cancelled waiter: %v", err)
		}
		if starts, _ := rt.snapshot(); len(starts) != 2 {
			t.Fatalf("%d requests started, want 2", len(starts))
		}
	})
}

func TestNewClient_PacerUsesTheConfiguredASTInterval(t *testing.T) {
	// Catches: a NewClient that builds its pacer with another interval than Limits.ASTInterval
	// (for example none), so that the pacing tested above would never be active in production. The
	// check reads the pacer, because the interval cannot be seen from outside without waiting.
	limits := DefaultLimits()
	limits.ASTInterval = 7 * time.Second
	cluster := cucmfake.LoadCluster(t, cucmfake.ClusterOptions{Port: 443, Insecure: true})
	client, err := NewClient(cluster, cluster.Credentials, limits)
	if err != nil {
		t.Fatal(err)
	}
	if client.pacer == nil || client.pacer.interval != 7*time.Second {
		t.Fatalf("pacer = %+v, want one with the interval 7s", client.pacer)
	}
}
