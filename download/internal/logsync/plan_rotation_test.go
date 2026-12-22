package logsync_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	auditApp = "/var/log/active/audit/AuditApp/"
	vosDir   = "/var/log/active/audit/vos/"
	tomcat   = "/var/log/active/tomcat/logs/"
)

var planNow = time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)

// stable returns the observations of a previous listing that showed the files unchanged.
func stable(files ...cucm.RemoteFile) map[string]logsync.Observation {
	previous := make(map[string]logsync.Observation, len(files))
	for _, file := range files {
		previous[file.AbsolutePath] = logsync.Observation{ModifiedDate: file.ModifiedDate, Size: file.Size}
	}
	return previous
}

func discoveredPaths(plan logsync.PlanResult) []string {
	paths := make([]string, 0, len(plan.Discover))
	for _, file := range plan.Discover {
		paths = append(paths, file.Key.RemotePath)
	}
	slices.Sort(paths)
	return paths
}

func TestPlan_NumberedRotatedFile_CarriesItsRenamePrefix(t *testing.T) {
	// Catches: a Discover entry without the family prefix, so that Discover cannot skip
	// the renamed file and every vos rotation fetches it again; and a prefix that is
	// taken from the wrong place.
	file := remote("vos-audit.log.12", vosDir+"vos-audit.log.12", "d1", 100)
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c1", Node: "n1", Service: service(nil, nil),
		Listed: []cucm.RemoteFile{file}, Previous: stable(file), Now: planNow})
	want := []state.DiscoveredFile{{
		Key: state.FileKey{Cluster: "c1", Node: "n1", RemotePath: vosDir + "vos-audit.log.12",
			RemoteModified: "d1", RemoteSize: 100},
		Service: "Cisco CallManager", Name: "vos-audit.log.12", Priority: 2,
		RenamePrefix: vosDir + "vos-audit.log.",
	}}
	if !reflect.DeepEqual(plan.Discover, want) {
		t.Fatalf("Discover = %+v\nwant %+v", plan.Discover, want)
	}
}

func TestPlan_FilesThatAreNotNumberedRotatedFiles_HaveNoRenamePrefix(t *testing.T) {
	// Catches: a prefix on a closed .gz file, on the dated Tomcat log or on a plain file, which
	// would let Discover treat unrelated content as a rename.
	closed := remote("trace.log.1.gz", "/p/trace.log.1.gz", "m", 5)
	dated := remote("catalina.2026-11-10.log", tomcat+"catalina.2026-11-10.log", "m", 5)
	plain := remote("notes.txt", "/p/notes.txt", "m", 5)
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
		Listed: []cucm.RemoteFile{closed, dated, plain}, Previous: stable(dated, plain), Now: planNow})
	if len(plan.Discover) != 3 {
		t.Fatalf("Discover = %+v, want three files", plan.Discover)
	}
	for _, file := range plan.Discover {
		if file.RenamePrefix != "" {
			t.Fatalf("%s has RenamePrefix %q, want none", file.Key.RemotePath, file.RenamePrefix)
		}
	}
}

func TestPlan_NewestNumberedFile_IsObservedButNotRecordedAndCounted(t *testing.T) {
	// Catches: the growing Audit<digits>.log being recorded although two listings looked equal
	// a held file that is not observed (the check of the next listing would never
	// restart), and a missing Active count.
	older := remote("Audit00000026.log", auditApp+"Audit00000026.log", "m26", 2000)
	newest := remote("Audit00000027.log", auditApp+"Audit00000027.log", "m27", 500)
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
		Listed: []cucm.RemoteFile{older, newest}, Previous: stable(older, newest), Now: planNow})
	if got, want := discoveredPaths(plan), []string{auditApp + "Audit00000026.log"}; !slices.Equal(got, want) {
		t.Fatalf("recorded %v, want %v", got, want)
	}
	if plan.Active != 1 {
		t.Fatalf("Active = %d, want 1", plan.Active)
	}
	if got, want := plan.Observed[newest.AbsolutePath], (logsync.Observation{ModifiedDate: "m27", Size: 500}); got != want {
		t.Fatalf("Observed[newest] = %+v, want %+v", got, want)
	}
	if len(plan.Observed) != 2 {
		t.Fatalf("Observed = %+v, want both files", plan.Observed)
	}
}

func TestPlan_NumberedFileThatIsNoLongerNewest_IsRecordedAfterTwoEqualListings(t *testing.T) {
	// Catches: a file that stays held after the next number appeared (it would never be fetched),
	// and a rotation that skips the two-listings rule (when the file stops being the newest
	// the stability rule applies).
	old := remote("Audit00000027.log", auditApp+"Audit00000027.log", "m27", 2000)
	next := remote("Audit00000028.log", auditApp+"Audit00000028.log", "m28", 10)
	input := logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil), Now: planNow,
		Listed: []cucm.RemoteFile{old, next}}

	input.Previous = stable(old) // the old file was seen once as the newest, the next one is new
	plan := logsync.Plan(input)
	if got, want := discoveredPaths(plan), []string{auditApp + "Audit00000027.log"}; !slices.Equal(got, want) {
		t.Fatalf("recorded %v, want %v", got, want)
	}
	if plan.Active != 1 {
		t.Fatalf("Active = %d, want 1 (the new file)", plan.Active)
	}

	input.Previous = nil // no earlier sighting: the old file is still only a first sighting
	if got := discoveredPaths(logsync.Plan(input)); len(got) != 0 {
		t.Fatalf("recorded %v at the first sighting", got)
	}
}

func TestPlan_NumberedFile_IsRecordedOnlyWhenTheSizeStayedTheSameAndItIsNotNewest(t *testing.T) {
	// Catches: a hold that replaces the stability check instead of adding to it: a file that is
	// no longer the newest but still changed is not recorded.
	old := remote("Audit00000027.log", auditApp+"Audit00000027.log", "m27", 2000)
	next := remote("Audit00000028.log", auditApp+"Audit00000028.log", "m28", 10)
	previous := map[string]logsync.Observation{old.AbsolutePath: {ModifiedDate: "m27", Size: 1999}}
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
		Listed: []cucm.RemoteFile{old, next}, Previous: previous, Now: planNow})
	if got := discoveredPaths(plan); len(got) != 0 {
		t.Fatalf("recorded %v, want nothing", got)
	}
}

func TestPlan_DatedLog_IsHeldWhileNewestAndReleasedTwoUTCDaysLater(t *testing.T) {
	// Catches: manager.<today>.log that is fetched while it grows, a release that is one
	// day too early or too late, and a Now that is not passed on (the zero time would release
	// every dated file).
	cases := []struct {
		name    string
		now     time.Time
		fetched bool
		active  int
	}{
		{"same-day", time.Date(2026, 11, 18, 23, 59, 59, 0, time.UTC), false, 1},
		{"one-day-later", time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC), false, 1},
		{"two-days-later-at-midnight", time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC), true, 0},
		{"three-days-later", time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC), true, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			file := remote("manager.2026-11-18.log", tomcat+"manager.2026-11-18.log", "m", 40)
			plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
				Listed: []cucm.RemoteFile{file}, Previous: stable(file), Now: c.now})
			if got := len(plan.Discover) == 1; got != c.fetched {
				t.Fatalf("fetched = %v, want %v (%+v)", got, c.fetched, plan.Discover)
			}
			if plan.Active != c.active {
				t.Fatalf("Active = %d, want %d", plan.Active, c.active)
			}
		})
	}
}

func TestPlan_OlderDatedLog_IsRecordedWhileTheNewestIsHeld(t *testing.T) {
	// Catches: a dated group that holds every member instead of the newest one: yesterday's
	// catalina log is complete and must be fetched after two equal listings.
	yesterday := remote("catalina.2026-11-18.log", tomcat+"catalina.2026-11-18.log", "m1", 90)
	today := remote("catalina.2026-11-19.log", tomcat+"catalina.2026-11-19.log", "m2", 5)
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
		Listed: []cucm.RemoteFile{today, yesterday}, Previous: stable(yesterday, today), Now: planNow})
	if got, want := discoveredPaths(plan), []string{tomcat + "catalina.2026-11-18.log"}; !slices.Equal(got, want) {
		t.Fatalf("recorded %v, want %v", got, want)
	}
	if plan.Active != 1 {
		t.Fatalf("Active = %d, want 1", plan.Active)
	}
}

func TestPlan_RotatedVosFiles_AreNeverHeld(t *testing.T) {
	// Catches: vos-audit.log.N read as a numbered sequence, which would hold the highest number
	// and never fetch the oldest rotated file.
	files := []cucm.RemoteFile{
		remote("vos-audit.log.1", vosDir+"vos-audit.log.1", "d1", 100),
		remote("vos-audit.log.2", vosDir+"vos-audit.log.2", "d2", 100),
		remote("vos-audit.log.3", vosDir+"vos-audit.log.3", "d3", 100),
	}
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
		Listed: files, Previous: stable(files...), Now: planNow})
	if len(plan.Discover) != 3 || plan.Active != 0 {
		t.Fatalf("recorded %d files and held %d, want 3 and 0", len(plan.Discover), plan.Active)
	}
}

func TestPlan_SDLTextFile_IsNeverHeld(t *testing.T) {
	// Catches: the active rule reaching SDL files: an SDL name that looks like a numbered
	// sequence must not be held, because SDL files have their own rules.
	one := remote("SDL0001.txt", "/p/SDL0001.txt", "m1", 10)
	two := remote("SDL0002.txt", "/p/SDL0002.txt", "m2", 10)
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
		Listed: []cucm.RemoteFile{one, two}, Previous: stable(one, two), Now: planNow})
	if got, want := discoveredPaths(plan), []string{"/p/SDL0001.txt", "/p/SDL0002.txt"}; !slices.Equal(got, want) {
		t.Fatalf("recorded %v, want %v", got, want)
	}
	if plan.Active != 0 {
		t.Fatalf("Active = %d, want 0", plan.Active)
	}
}

func TestPlan_ClosedAndExcludedFiles_AreNotPartOfTheActiveRule(t *testing.T) {
	// Catches: a closed .gz file held as the newest of a sequence (it is complete and fetched at
	// once), an excluded name that is counted as held, and an excluded newest file that still
	// pushes its older sibling out of the hold: the sequence is among the class Other files, so
	// with Audit00000027.log excluded the file Audit00000026.log is the newest and is held.
	closed := remote("Audit00000028.log.gz", auditApp+"Audit00000028.log.gz", "m", 7)
	older := remote("Audit00000026.log", auditApp+"Audit00000026.log", "m", 7)
	excluded := remote("Audit00000027.log", auditApp+"Audit00000027.log", "m", 7)
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n",
		Service: service([]string{"Audit00000027.log"}, nil),
		Listed:  []cucm.RemoteFile{closed, older, excluded}, Previous: stable(older, excluded), Now: planNow})
	if got, want := discoveredPaths(plan), []string{auditApp + "Audit00000028.log.gz"}; !slices.Equal(got, want) {
		t.Fatalf("recorded %v, want %v", got, want)
	}
	if plan.Excluded != 1 || plan.Active != 1 {
		t.Fatalf("Excluded = %d, Active = %d, want 1 and 1", plan.Excluded, plan.Active)
	}
}

func TestPlan_ActiveFileFirstSighting_IsObservedForTheNextListing(t *testing.T) {
	// Catches: Active files that are skipped before they are observed: when the file stops being
	// the newest, the next listing must already know the sighting, otherwise the release takes
	// one more listing.
	file := remote("Audit00000001.log", auditApp+"Audit00000001.log", "m", 3)
	plan := logsync.Plan(logsync.PlanInput{Cluster: "c", Node: "n", Service: service(nil, nil),
		Listed: []cucm.RemoteFile{file}, Now: planNow})
	want := map[string]logsync.Observation{file.AbsolutePath: {ModifiedDate: "m", Size: 3}}
	if !reflect.DeepEqual(plan.Observed, want) || len(plan.Discover) != 0 || plan.Active != 1 {
		t.Fatalf("Observed = %+v, Discover = %+v, Active = %d", plan.Observed, plan.Discover, plan.Active)
	}
}
