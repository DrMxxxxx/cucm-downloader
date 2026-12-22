package logsync_test

import (
	"slices"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
)

const (
	skippedText = "service not activated on the node, not listed"
	againText   = "service listed again"
)

// listTimes returns when a service was listed on a node, as offsets from the start of the bubble.
func listTimes(r *rig, node, service string) []time.Duration {
	var times []time.Duration
	for _, call := range r.remote.listCalls() {
		if call.Node == node && call.Service == service {
			times = append(times, call.At.Sub(epoch))
		}
	}
	return times
}

// twoServices configures Cisco CallManager and Cisco Tomcat.
func twoServices(c *config.Cluster) {
	c.Services = append(c.Services, config.Service{Name: svcTC, ListInterval: 60 * time.Second, Priority: 2})
}

func TestSkipServices_SkippedServiceIsNotListedAndOthersAre(t *testing.T) {
	// Catches: a skip set that is ignored by step (the service is listed anyway), one that skips
	// every service of the node, and one that skips by position instead of by name. Skipping the
	// first of two configured services must leave the second at its normal rhythm: 0, 60 and 120 s.
	inBubble(t, twoServices, func(t *testing.T, r *rig) {
		r.addSDL(1)
		syncer := r.syncer(nil)
		syncer.SkipServices("n1", []string{svcCM})
		w := start(syncer, "n1")
		settle(130 * time.Second)
		if got := listTimes(r, "n1", svcCM); len(got) != 0 {
			t.Fatalf("the skipped service was listed at %v", got)
		}
		want := []time.Duration{0, 60 * time.Second, 120 * time.Second}
		if got := listTimes(r, "n1", svcTC); !slices.Equal(got, want) {
			t.Fatalf("the other service was listed at %v, want %v", got, want)
		}
		if r.countStatus("pending")+r.countStatus("stored") != 0 {
			t.Fatal("a file of the skipped service was discovered")
		}
		_ = w.stop(t)
	})
}

func TestSkipServices_ServiceLeavesTheSet_IsListedAgainAtOnceBecauseTheListingStateIsUntouched(t *testing.T) {
	// Catches: a skip that resets or advances the listing state (it is untouched). The service
	// is listed at 0 and 60 s, skipped from 70 s, and its next listing (120 s) falls into the skip.
	// After it leaves the set at 130.5 s it must be listed at the very next poll (131 s), not
	// only a whole interval later (190 s).
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addSDL(1)
		syncer := r.syncer(nil)
		w := start(syncer, "n1")
		settle(70 * time.Second)
		syncer.SkipServices("n1", []string{svcCM})
		settle(60*time.Second + 500*time.Millisecond)
		if got := listTimes(r, "n1", svcCM); !slices.Equal(got, []time.Duration{0, 60 * time.Second}) {
			t.Fatalf("listings before the end of the skip at %v, want [0s 1m0s]", got)
		}
		syncer.SkipServices("n1", nil)
		settle(2 * time.Second)
		got := listTimes(r, "n1", svcCM)
		if len(got) != 3 || got[2] < 130*time.Second+500*time.Millisecond || got[2] > 132*time.Second {
			t.Fatalf("listings %v, want a third one within two seconds after the skip ended at 130.5s", got)
		}
		_ = w.stop(t)
	})
}

func TestSkipServices_SkipSetOfOneNode_DoesNotTouchAnotherNode(t *testing.T) {
	// Catches: a skip set that is kept per cluster instead of per node.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		syncer := r.syncer(nil)
		syncer.SkipServices("n1", []string{svcCM})
		w1, w2 := start(syncer, "n1"), start(syncer, "n2")
		settle(5 * time.Second)
		if got := listTimes(r, "n1", svcCM); len(got) != 0 {
			t.Errorf("n1 listed the skipped service at %v", got)
		}
		if got := listTimes(r, "n2", svcCM); len(got) != 1 {
			t.Errorf("n2 listed the service at %v, want once", got)
		}
		_ = w1.stop(t)
		_ = w2.stop(t)
	})
}

func TestSkipServices_ReplacesTheSetAndLogsEachChangeOnce(t *testing.T) {
	// Catches: a set that is added to instead of replaced, an INFO line that is missing, repeated for
	// an unchanged set or logged for a service that is not in the set, a duplicate name in the input
	// that logs twice, and wrong attributes. Steps: [CM] enters CM; [CM] again changes nothing;
	// [TC, TC] enters TC and releases CM; nil releases TC; an empty list again is silent.
	inBubble(t, twoServices, func(t *testing.T, r *rig) {
		syncer := r.syncer(nil)
		type logged struct{ msg, service string }
		collect := func() []logged {
			var seen []logged
			for _, record := range r.logs.Records() {
				if record.Msg == skippedText || record.Msg == againText {
					if record.Level.String() != "INFO" || record.Attrs["cluster"] != cluster1 || record.Attrs["node"] != "n1" {
						t.Errorf("record %+v has the wrong level or attributes", record)
					}
					seen = append(seen, logged{record.Msg, record.Attrs["service"].(string)})
				}
			}
			return seen
		}
		steps := []struct {
			set  []string
			want []logged
		}{
			{[]string{svcCM}, []logged{{skippedText, svcCM}}},
			{[]string{svcCM}, []logged{{skippedText, svcCM}}},
			{[]string{svcTC, svcTC}, []logged{{skippedText, svcCM}, {skippedText, svcTC}, {againText, svcCM}}},
			{nil, []logged{{skippedText, svcCM}, {skippedText, svcTC}, {againText, svcCM}, {againText, svcTC}}},
			{[]string{}, []logged{{skippedText, svcCM}, {skippedText, svcTC}, {againText, svcCM}, {againText, svcTC}}},
		}
		for index, step := range steps {
			syncer.SkipServices("n1", step.set)
			if seen := collect(); !slices.Equal(seen, step.want) {
				t.Fatalf("after step %d (%v): log = %v, want %v", index+1, step.set, seen, step.want)
			}
		}
	})
}

func TestSkipServices_ReplacedSet_ListsTheReleasedServiceAndSkipsTheNewOne(t *testing.T) {
	// Catches: a replacement that keeps the old skip (the released service stays unlisted) or does
	// not apply the new one. CM is skipped first, then the set becomes [TC] at 10 s.
	inBubble(t, twoServices, func(t *testing.T, r *rig) {
		syncer := r.syncer(nil)
		syncer.SkipServices("n1", []string{svcCM})
		w := start(syncer, "n1")
		settle(10*time.Second + 500*time.Millisecond)
		syncer.SkipServices("n1", []string{svcTC})
		settle(200 * time.Second)
		cm, tc := listTimes(r, "n1", svcCM), listTimes(r, "n1", svcTC)
		if len(cm) == 0 || cm[0] < 10*time.Second+500*time.Millisecond || cm[0] > 12*time.Second {
			t.Errorf("CM listed at %v, want first right after its release at 10.5s", cm)
		}
		if len(tc) != 1 || tc[0] != 0 {
			t.Errorf("TC listed at %v, want only at 0s (skipped from 10.5s on)", tc)
		}
		_ = w.stop(t)
	})
}

func TestSkipServices_FilesQueuedBeforeTheSkip_AreStillDownloaded(t *testing.T) {
	// Catches: a skip that also stops the downloads of files that were already found (the doc of
	// SkipServices promises that they are still downloaded). Downloads are held back by the gate
	// until after the skip.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.gate.open.Store(false)
		r.addSDL(1)
		syncer := r.syncer(nil)
		w := start(syncer, "n1")
		settle(5 * time.Second)
		if r.countStatus("pending") != 1 {
			t.Fatalf("pending = %d, want the one listed file", r.countStatus("pending"))
		}
		syncer.SkipServices("n1", []string{svcCM})
		r.gate.open.Store(true)
		settle(5 * time.Second)
		if r.countStatus("stored") != 1 {
			t.Fatalf("stored = %d, want the queued file downloaded", r.countStatus("stored"))
		}
		_ = w.stop(t)
	})
}
