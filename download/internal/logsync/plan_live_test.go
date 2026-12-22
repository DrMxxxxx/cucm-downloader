package logsync_test

import (
	"reflect"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

func TestClassify_LiveSelection_FollowsAD100InItsFiveRules(t *testing.T) {
	// In order: (1) an SDL name in any form is never live, also .gzo; (2) a name ending in .gz
	// is never live; (3) a live_include match is live, also when an exclude matches; (4) an exclude
	// match is excluded; (5) .gz is closed. catalina.out is live with live_include and no .gzo
	// suffix. Catches: SDL files in the live mode (their only copy would be a growing file), a closed
	// call log that is taken for live (calllogs_* matches it too), a live file swallowed by an
	// exclude, and the old rule that live files need the .gzo suffix.
	cases := []struct {
		name    string
		file    string
		exclude []string
		live    []string
		want    logsync.Class
	}{
		{"catalina-out-is-live", "catalina.out", nil, []string{"catalina.out"}, logsync.ClassLive},
		{"catalina-out-without-live-include-is-other", "catalina.out", nil, nil, logsync.ClassOther},
		{"catalina-out-1-does-not-match-the-pattern", "catalina.out.1", nil, []string{"catalina.out"}, logsync.ClassOther},
		{"call-log-active", "calllogs_00000001.txt.gzo", []string{"*.gzo"}, []string{"calllogs_*"}, logsync.ClassLive},
		{"call-log-closed-is-never-live", "calllogs_00000001.txt.gz", []string{"*.gzo"}, []string{"calllogs_*"}, logsync.ClassClosed},
		{"closed-matching-the-star-is-never-live", "x.gz", nil, []string{"*"}, logsync.ClassClosed},
		{"live-beats-the-exclude", "catalina.out", []string{"catalina.out"}, []string{"catalina.out"}, logsync.ClassLive},
		{"exclude-without-live-include", "catalina.out", []string{"catalina.out"}, nil, logsync.ClassExcluded},
		{"sdl-active-is-never-live", "SDL001_100_000001.txt.gzo", nil, []string{"*"}, logsync.ClassOther},
		{"sdl-active-with-exclude-is-excluded-not-live", "SDL001_100_000001.txt.gzo", []string{"*.gzo"}, []string{"SDL*"}, logsync.ClassExcluded},
		{"sdl-lower-case-active-is-never-live", "sdl001_100_000001.txt.gzo", nil, []string{"sdl*"}, logsync.ClassOther},
		{"sdl-plain-is-never-live", "SDL001_100_000001.txt", nil, []string{"*"}, logsync.ClassOther},
		{"sdl-closed-stays-closed", "SDL001_100_000001.txt.gz", nil, []string{"*"}, logsync.ClassClosed},
		{"sdl-name-without-suffix-is-never-live", "SDLfoo", nil, []string{"*"}, logsync.ClassOther},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := logsync.Classify(c.file, service(c.exclude, c.live)); got != c.want {
				t.Fatalf("Classify(%q) = %q, want %q", c.file, got, c.want)
			}
		})
	}
}

func TestPlan_ClosedCallLogWhoseActiveNameIsLive_IsASuccessorCandidateAndNotDiscovered(t *testing.T) {
	// The closed calllogs_1.txt.gz would be the end of the live calllogs_1.txt.gzo, so
	// it goes to Successors, with every field of a discovered file, and not to Discover. Closed files
	// whose active name is not live (an SDL file, another name) stay in Discover. The active files
	// are live. Catches: a successor that is also discovered (it would be stored in logs/ and read
	// twice), a successor that is dropped, and fields that differ from a discovered file.
	listing := []struct{ name, path, modified string }{
		{"calllogs_1.txt.gz", "/p/calllogs_1.txt.gz", "m1"},
		{"calllogs_2.txt.gzo", "/p/calllogs_2.txt.gzo", "m2"},
		{"SDL001_100_000001.txt.gz", "/p/SDL001_100_000001.txt.gz", "m3"},
		{"other_1.txt.gz", "/p/other_1.txt.gz", "m4"},
	}
	input := logsync.PlanInput{Cluster: "c1", Node: "n1", Service: service([]string{"*.gzo"}, []string{"calllogs_*"})}
	for index, file := range listing {
		input.Listed = append(input.Listed, remote(file.name, file.path, file.modified, int64(10+index)))
	}
	plan := logsync.Plan(input)

	wantSuccessor := []state.DiscoveredFile{{
		Key:     state.FileKey{Cluster: "c1", Node: "n1", RemotePath: "/p/calllogs_1.txt.gz", RemoteModified: "m1", RemoteSize: 10},
		Service: "Cisco CallManager", Name: "calllogs_1.txt.gz", Priority: 2,
	}}
	if !reflect.DeepEqual(plan.Successors, wantSuccessor) {
		t.Fatalf("Successors = %+v\nwant       %+v", plan.Successors, wantSuccessor)
	}
	var discovered []string
	for _, file := range plan.Discover {
		discovered = append(discovered, file.Name)
	}
	if !reflect.DeepEqual(discovered, []string{"SDL001_100_000001.txt.gz", "other_1.txt.gz"}) {
		t.Fatalf("Discover = %v, want the SDL file and the other closed file", discovered)
	}
	if len(plan.Live) != 1 || plan.Live[0].Name != "calllogs_2.txt.gzo" {
		t.Fatalf("Live = %+v, want the active call log", plan.Live)
	}
}

func TestPlan_WithoutLiveInclude_EveryClosedFileIsDiscoveredAndNothingIsLive(t *testing.T) {
	// Without live_include nothing is a successor candidate and nothing is live. Catches: a candidate
	// rule that does not look at the configuration, which would hold every closed file back.
	plan := logsync.Plan(logsync.PlanInput{
		Cluster: "c1", Node: "n1", Service: service([]string{"*.gzo"}, nil),
		Listed: []cucm.RemoteFile{
			remote("calllogs_1.txt.gz", "/p/calllogs_1.txt.gz", "m1", 10),
			remote("calllogs_1.txt.gzo", "/p/calllogs_1.txt.gzo", "m2", 5),
		},
	})
	if len(plan.Successors) != 0 || len(plan.Live) != 0 || len(plan.Discover) != 1 || plan.Discover[0].Name != "calllogs_1.txt.gz" || plan.Excluded != 1 {
		t.Fatalf("plan = %+v, want the closed file discovered, the active one excluded, no successor and nothing live", plan)
	}
}

func TestPlan_SuccessorOfATomcatFile_DoesNotExist(t *testing.T) {
	// catalina.out has no closed successor: a closed file whose name plus "o" does not match
	// live_include is an ordinary closed file. Catches: a candidate rule that matches any name.
	plan := logsync.Plan(logsync.PlanInput{
		Cluster: "c1", Node: "n1", Service: config.Service{Name: "Cisco Tomcat", Priority: 3, LiveInclude: []string{"catalina.out"}},
		Listed: []cucm.RemoteFile{
			remote("catalina.out", "/t/catalina.out", "m1", 7),
			remote("catalina.log.gz", "/t/catalina.log.gz", "m2", 3),
		},
	})
	if len(plan.Successors) != 0 || len(plan.Live) != 1 || plan.Live[0].Name != "catalina.out" ||
		len(plan.Discover) != 1 || plan.Discover[0].Name != "catalina.log.gz" {
		t.Fatalf("plan = %+v", plan)
	}
}
