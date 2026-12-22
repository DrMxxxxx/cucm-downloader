package logsync_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
)

var errLogin = fmt.Errorf("%w: status 401", cucm.ErrAuth)

func TestAuthGuard_BeforeTheFirstSuccess_RequestsGoOutOneAtATime(t *testing.T) {
	// Catches: three node workers that start together and send three logins at once before the
	// first answer is known. The first call is held. While it is in flight no second
	// request may reach the client. Once it has succeeded, the waiting nodes go on.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		hold := make(chan struct{})
		r.remote.setHold(hold)
		syncer := r.syncer(nil)
		workers := []*worker{start(syncer, "n1"), start(syncer, "n2"), start(syncer, "n3")}
		settle(10 * time.Second)
		if got := r.remote.serviceCalls(); got != 1 {
			t.Fatalf("%d requests reached the client before the first one finished, want 1", got)
		}
		close(hold)
		settle(10 * time.Second)
		if got := r.remote.serviceCalls(); got != 3 {
			t.Fatalf("%d service list requests after the first success, want 3 (one per node)", got)
		}
		if got := r.remote.maxServiceInFlight(); got != 1 {
			t.Fatalf("%d requests in flight at once during the proof phase, want 1", got)
		}
		if got := len(r.remote.listCalls()); got != 3 {
			t.Fatalf("%d listings, want 3 (every node lists after the proof)", got)
		}
		for _, w := range workers {
			_ = w.stop(t)
		}
	})
}

func TestAuthGuard_LoginRejected_StopsTheWholeClusterAfterOneBadLogin(t *testing.T) {
	// Catches: three nodes that each send their own bad login (the account locks), a stop that
	// covers only the node that saw the 401, further requests after the stop, and a later worker
	// that is allowed to try again. The count of requests that reached the client is the number of
	// bad logins sent.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addSDL(1)
		r.remote.setServiceFault(errLogin, false)
		syncer := r.syncer(nil)
		workers := []*worker{start(syncer, "n1"), start(syncer, "n2"), start(syncer, "n3")}
		for index, w := range workers {
			if err := w.wait(); !errors.Is(err, cucm.ErrAuth) {
				t.Fatalf("worker %d returned %v, want an error wrapping ErrAuth", index, err)
			}
		}
		if got := r.remote.serviceCalls(); got != 1 {
			t.Fatalf("%d bad logins were sent, want exactly 1", got)
		}
		late := start(syncer, "n1")
		if err := late.wait(); !errors.Is(err, cucm.ErrAuth) {
			t.Fatalf("a late worker returned %v, want ErrAuth", err)
		}
		if calls, lists, gets := r.remote.serviceCalls(), len(r.remote.listCalls()), r.remote.totalGets(); calls != 1 || lists != 0 || gets != 0 {
			t.Fatalf("after the stop: %d service calls, %d listings, %d downloads; want 1, 0, 0", calls, lists, gets)
		}
	})
}

func TestAuthGuard_LoginRejectedLater_StopsEveryRequestOfTheCluster(t *testing.T) {
	// Catches: a stop that does not apply once the login has worked before (a password change at
	// run time). Requests that were already started may still fail (a known residual
	// risk), so at most one bad login per node is allowed, and nothing may follow the stop.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.listErr = func(call int) error {
			if call > 3 {
				return errLogin
			}
			return nil
		}
		syncer := r.syncer(nil)
		workers := []*worker{start(syncer, "n1"), start(syncer, "n2"), start(syncer, "n3")}
		settle(65 * time.Second) // the first three listings work, the second round at 60 s is rejected
		for index, w := range workers {
			if err := w.wait(); !errors.Is(err, cucm.ErrAuth) {
				t.Fatalf("worker %d returned %v, want an error wrapping ErrAuth", index, err)
			}
		}
		bad := len(r.remote.listCalls()) - 3
		if bad < 1 || bad > 3 {
			t.Fatalf("%d bad logins, want between 1 and one per node", bad)
		}
		before := len(r.remote.listCalls())
		settle(time.Hour)
		if got := len(r.remote.listCalls()); got != before {
			t.Fatalf("%d requests after the stop", got-before)
		}
	})
}

func TestAuthGuard_ResetAuth_LiftsTheStopAndRequestsAreSerialAgain(t *testing.T) {
	// Catches: a stop that never ends (the cluster would stay dead after the 15-minute pause), a
	// reset that does not return to one-at-a-time (three workers would then try the possibly
	// still wrong password together), and a worker that is not stopped before the reset.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.setServiceFault(errLogin, false)
		syncer := r.syncer(nil)
		if err := start(syncer, "n1").wait(); !errors.Is(err, cucm.ErrAuth) {
			t.Fatalf("first worker: %v", err)
		}
		if err := start(syncer, "n2").wait(); !errors.Is(err, cucm.ErrAuth) {
			t.Fatalf("second worker: %v", err)
		}
		if got := r.remote.serviceCalls(); got != 1 {
			t.Fatalf("%d bad logins before the reset, want 1", got)
		}
		syncer.ResetAuth()
		r.remote.setServiceFault(nil, false)
		hold := make(chan struct{})
		r.remote.setHold(hold)
		workers := []*worker{start(syncer, "n1"), start(syncer, "n2"), start(syncer, "n3")}
		settle(5 * time.Second)
		if got := r.remote.serviceCalls(); got != 2 {
			t.Fatalf("%d requests after the reset, want exactly one new request while it is unproven", got)
		}
		close(hold)
		settle(5 * time.Second)
		if got := r.remote.serviceCalls(); got != 4 {
			t.Fatalf("%d requests in total, want 4", got)
		}
		if got := len(r.remote.listCalls()); got != 3 {
			t.Fatalf("%d listings after the reset, want 3", got)
		}
		for _, w := range workers {
			_ = w.stop(t)
		}
	})
}

func TestAuthGuard_PanicInARequest_ReleasesTheTurnForTheNextNode(t *testing.T) {
	// Catches: a crashed first request that keeps the one-at-a-time slot for ever, so that every
	// other node waits for it and the cluster is dead without any log line.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.setServiceFault(nil, true)
		syncer := r.syncer(nil)
		crashed := startRecovering(syncer, "n1")
		if err := crashed.wait(); err == nil || !strings.Contains(err.Error(), "remote exploded in SelectLogFiles") {
			t.Fatalf("n1 returned %v, want the panic", err)
		}
		r.remote.setServiceFault(nil, false)
		next := start(syncer, "n2")
		settle(5 * time.Second)
		if lists := r.remote.listCalls(); len(lists) == 0 || lists[0].Node != "n2" {
			t.Fatalf("n2 did not get its turn: %+v", lists)
		}
		_ = next.stop(t)
	})
}

func TestAuthGuard_WaitingNode_LeavesWhenItsContextIsCancelled(t *testing.T) {
	// Catches: a node that waits for the first request without watching its context (shutdown would
	// hang behind a slow login), and a cancelled waiter that still sends its request afterwards.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		hold := make(chan struct{})
		r.remote.setHold(hold)
		syncer := r.syncer(nil)
		first := start(syncer, "n1")
		settle(time.Second) // n1 now holds the turn with a request that waits for hold
		second := start(syncer, "n2")
		settle(5 * time.Second)
		second.cancel()
		err := second.wait()
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("the waiting node returned %v", err)
		}
		if got := r.remote.serviceCalls(); got != 1 {
			t.Fatalf("%d requests reached the client, want only the first", got)
		}
		close(hold)
		settle(5 * time.Second)
		if got := r.remote.serviceCalls(); got != 1 {
			t.Fatalf("the cancelled node sent a request afterwards: %d calls", got)
		}
		_ = first.stop(t)
	})
}

func TestRunNode_CancelledInsideAListingRequest_ReturnsNilAsDocumented(t *testing.T) {
	// Catches: the documented result "It returns nil when ctx ends" not holding. A worker that is
	// cancelled inside a listing request returns the context error instead, which only the
	// supervisor happens to tolerate (it checks its own context first).
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.setListBlock(make(chan struct{}))
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		w.cancel()
		if err := w.wait(); err != nil {
			t.Fatalf("RunNode returned %v after the cancellation, the documentation says nil", err)
		}
	})
}
