package logsync_test

import (
	"reflect"
	"slices"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

func service(exclude, live []string) config.Service {
	return config.Service{Name: "Cisco CallManager", Priority: 2, Exclude: exclude, LiveInclude: live}
}

func TestClassify_Table_FollowsAD8(t *testing.T) {
	// Catches: the old filter bug (one matching exclude pattern must be enough), live files that
	// the default *.gzo exclude swallows, SDL files that a pattern that slipped past Load drops,
	// and a class Other file that is fetched at once.
	cases := []struct {
		name    string
		file    string
		exclude []string
		live    []string
		want    logsync.Class
	}{
		{"closed-gz", "trace_01.gz", nil, nil, logsync.ClassClosed},
		{"no-suffix-is-other", "trace_01.txt", nil, nil, logsync.ClassOther},
		{"gzo-without-patterns-is-other", "trace_01.gzo", nil, nil, logsync.ClassOther},
		{"exclude-beats-closed", "debug_01.gz", []string{"debug*"}, nil, logsync.ClassExcluded},
		{"second-pattern-is-enough", "b.log", []string{"a*", "*.log"}, nil, logsync.ClassExcluded},
		{"last-pattern-is-enough", "x.dat", []string{"a*", "b*", "*.dat"}, nil, logsync.ClassExcluded},
		{"no-pattern-matches", "keep.gz", []string{"a*", "*.log"}, nil, logsync.ClassClosed},
		{"gzo-excluded", "other.gzo", []string{"*.gzo"}, nil, logsync.ClassExcluded},
		{"live-wins-over-gzo-exclude", "calllogs_01.gzo", []string{"*.gzo"}, []string{"calllogs_*"}, logsync.ClassLive},
		{"live-pattern-needs-gzo-suffix", "calllogs_01.txt.gz", []string{"*.gzo"}, []string{"calllogs_*"}, logsync.ClassClosed},
		{"live-pattern-without-suffix-is-live", "calllogs_01", nil, []string{"calllogs_*"}, logsync.ClassLive},
		{"gzo-not-matching-live-is-excluded", "SDL001_100_000001.txt.gzo", []string{"*.gzo"}, []string{"calllogs_*"}, logsync.ClassExcluded},
		{"sdl-closed-never-excluded-by-star", "SDL001_100_000001.txt.gz", []string{"*"}, nil, logsync.ClassClosed},
		{"sdl-closed-never-excluded-by-name", "SDL001_100_000001.txt.gz", []string{"SDL*.txt.gz"}, nil, logsync.ClassClosed},
		{"sdl-lower-case-never-excluded", "sdl001_100_000001.txt.gz", []string{"*.gz"}, nil, logsync.ClassClosed},
		{"sdl-uncompressed-never-excluded", "SDL001_100_000001.txt", []string{"*.txt"}, nil, logsync.ClassOther},
		{"sdl-other-name-never-excluded", "SDLfoo", []string{"SDL*"}, nil, logsync.ClassOther},
		{"non-sdl-still-excluded-by-star", "trace.gz", []string{"*"}, nil, logsync.ClassExcluded},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := logsync.Classify(c.file, service(c.exclude, c.live)); got != c.want {
				t.Fatalf("Classify(%q) = %q, want %q", c.file, got, c.want)
			}
		})
	}
}

func remote(name, path, modified string, size int64) cucm.RemoteFile {
	return cucm.RemoteFile{Name: name, AbsolutePath: path, ModifiedDate: modified, Size: size}
}

func TestPlan_ClosedFile_IsDiscoveredWithItsFullKey(t *testing.T) {
	// Catches: a key field that is lost or swapped (the version identity), a wrong
	// priority or service, and a name that is not the listed one.
	plan := logsync.Plan(logsync.PlanInput{
		Cluster: "c1", Node: "n1", Service: service(nil, nil),
		Listed: []cucm.RemoteFile{remote("a.gz", "/x/a.gz", "Fri Nov 06 12:00:01 CET 2026", 1234)},
	})
	want := []state.DiscoveredFile{{
		Key: state.FileKey{Cluster: "c1", Node: "n1", RemotePath: "/x/a.gz",
			RemoteModified: "Fri Nov 06 12:00:01 CET 2026", RemoteSize: 1234},
		Service: "Cisco CallManager", Name: "a.gz", Priority: 2,
	}}
	if !reflect.DeepEqual(plan.Discover, want) {
		t.Fatalf("Discover = %+v\nwant %+v", plan.Discover, want)
	}
	if len(plan.Live) != 0 || plan.Excluded != 0 || len(plan.Observed) != 0 {
		t.Fatalf("unexpected extras: %+v", plan)
	}
}

func TestPlan_EmptyListedName_UsesTheBaseOfThePath(t *testing.T) {
	// Catches: a file without a listed name that is classified by its empty name, or stored with
	// an empty name.
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
		Listed: []cucm.RemoteFile{remote("", "/x/y/b.gz", "m", 1)}})
	if len(plan.Discover) != 1 || plan.Discover[0].Name != "b.gz" {
		t.Fatalf("Discover = %+v, want one file named b.gz", plan.Discover)
	}
}

func TestPlan_MixedListing_SplitsIntoTheFourClasses(t *testing.T) {
	// Catches: a class that is dropped or counted twice, and order changes within Discover.
	listing := []cucm.RemoteFile{
		remote("one.gz", "/p/one.gz", "m", 1),
		remote("skip.gzo", "/p/skip.gzo", "m", 2),
		remote("calllogs_1.gzo", "/p/calllogs_1.gzo", "m", 3),
		remote("plain.txt", "/p/plain.txt", "m", 4),
		remote("two.gz", "/p/two.gz", "m", 5),
	}
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n",
		Service: service([]string{"*.gzo"}, []string{"calllogs_*"}), Listed: listing})
	var names []string
	for _, file := range plan.Discover {
		names = append(names, file.Name)
	}
	if !slices.Equal(names, []string{"one.gz", "two.gz"}) {
		t.Fatalf("Discover names = %v", names)
	}
	if plan.Excluded != 1 || len(plan.Live) != 1 || plan.Live[0].Name != "calllogs_1.gzo" {
		t.Fatalf("Excluded = %d, Live = %+v", plan.Excluded, plan.Live)
	}
	if want := (logsync.Observation{ModifiedDate: "m", Size: 4}); plan.Observed["/p/plain.txt"] != want || len(plan.Observed) != 1 {
		t.Fatalf("Observed = %+v", plan.Observed)
	}
}

func TestPlan_ClassOther_NeedsTwoIdenticalListings(t *testing.T) {
	// Catches: a growing file that is fetched while it is written (disk waste), a stability
	// check that ignores the size or the date, one that never fires, and Observed that does not
	// hold the latest sighting for the next round.
	listed := func(modified string, size int64) []cucm.RemoteFile {
		return []cucm.RemoteFile{remote("g.txt", "/p/g.txt", modified, size)}
	}
	same := map[string]logsync.Observation{"/p/g.txt": {ModifiedDate: "m1", Size: 10}}
	cases := []struct {
		name     string
		previous map[string]logsync.Observation
		listed   []cucm.RemoteFile
		fetch    bool
	}{
		{"first-sighting", nil, listed("m1", 10), false},
		{"empty-previous", map[string]logsync.Observation{}, listed("m1", 10), false},
		{"unchanged", same, listed("m1", 10), true},
		{"size-changed", same, listed("m1", 11), false},
		{"date-changed", same, listed("m2", 10), false},
		{"other-path-was-stable", map[string]logsync.Observation{"/p/else.txt": {ModifiedDate: "m1", Size: 10}}, listed("m1", 10), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
				Listed: c.listed, Previous: c.previous})
			if got := len(plan.Discover) == 1; got != c.fetch {
				t.Fatalf("fetched = %v, want %v (%+v)", got, c.fetch, plan.Discover)
			}
			seen := plan.Observed["/p/g.txt"]
			if seen.ModifiedDate != c.listed[0].ModifiedDate || seen.Size != c.listed[0].Size {
				t.Fatalf("Observed = %+v, want the latest sighting", seen)
			}
		})
	}
}

func TestPlan_SDLFiles_AreReportedForGapDetectionWhetherFetchedOrNot(t *testing.T) {
	// Catches: SDL numbers that are missing from the sequence because the file is still waiting
	// (class Other) or was not fetched, which would show a gap that is none, and a version text
	// that does not combine date and size.
	listing := []cucm.RemoteFile{
		remote("SDL001_100_000007.txt.gz", "/p/a", "d1", 100),
		remote("SDL001_100_000008.txt", "/p/b", "d2", 200),   // class Other, first sighting
		remote("sdl002_5_9.TXT.GZ", "/p/c", "d3", 300),       // any case
		remote("SDL001_100_000009.txt.gzo", "/p/d", "d4", 1), // active file: not a sequence record
		remote("SDL_notanumber.txt.gz", "/p/e", "d5", 1),
		remote("other.gz", "/p/f", "d6", 1),
	}
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil), Listed: listing})
	want := []logsync.SequenceRecord{
		{Stream: "SDL001_100", Number: 7, Version: "d1|100"},
		{Stream: "SDL001_100", Number: 8, Version: "d2|200"},
		{Stream: "sdl002_5", Number: 9, Version: "d3|300"},
	}
	if !reflect.DeepEqual(plan.Sequence, want) {
		t.Fatalf("Sequence = %+v\nwant %+v", plan.Sequence, want)
	}
}

func TestPlan_DoesNotChangeItsInput(t *testing.T) {
	// Catches: a pure function that writes into the listing or into the previous observations.
	listed := []cucm.RemoteFile{remote("g.txt", "/p/g.txt", "m", 5), remote("a.gz", "/p/a.gz", "m", 1)}
	previous := map[string]logsync.Observation{"/p/g.txt": {ModifiedDate: "m", Size: 5}}
	listedCopy, previousCopy := slices.Clone(listed), map[string]logsync.Observation{"/p/g.txt": {ModifiedDate: "m", Size: 5}}
	logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil), Listed: listed, Previous: previous})
	if !slices.Equal(listed, listedCopy) || !reflect.DeepEqual(previous, previousCopy) {
		t.Fatal("Plan changed its input")
	}
}
