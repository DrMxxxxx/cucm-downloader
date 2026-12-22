package logsync_test

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/config"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logcapture"
	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
)

const svcAudit = "Cisco Audit Logs"

// auditService is the configuration of a CUCM test system: the fixed active name is excluded.
func auditService(c *config.Cluster) {
	c.Services = []config.Service{{
		Name: svcAudit, ListInterval: 10 * time.Minute, Priority: 2, Exclude: []string{"vos-audit.log"},
	}}
}

// rotate simulates a numbered rotation on the fake node as CUCM does it: every path.N becomes
// path.(N+1) with its date, size and content unchanged, files beyond keep disappear, the file at
// path becomes path.1, and active is the new file at path.
func (f *fakeRemote) rotate(activePath string, keep int, active *remoteFile) {
	f.mu.Lock()
	defer f.mu.Unlock()
	moved := map[string]*remoteFile{}
	var order []string
	place := func(path string, file *remoteFile) {
		file.entry.AbsolutePath = path
		file.entry.Name = path[strings.LastIndex(path, "/")+1:]
		moved[path] = file
		order = append(order, path)
	}
	for _, path := range f.order {
		file := f.files[path]
		number, numbered := strings.CutPrefix(path, activePath+".")
		switch value, err := strconv.Atoi(number); {
		case path == activePath:
			place(activePath+".1", file)
		case numbered && err == nil && value+1 <= keep:
			place(fmt.Sprintf("%s.%d", activePath, value+1), file)
		case numbered && err == nil:
			// beyond the keep limit
		default:
			moved[path] = file
			order = append(order, path)
		}
	}
	active.entry.AbsolutePath = activePath
	active.entry.Name = activePath[strings.LastIndex(activePath, "/")+1:]
	moved[activePath] = active
	f.files, f.order = moved, append(order, activePath)
}

// newPlainFile builds an uncompressed file as CUCM lists a vos audit file.
func newPlainFile(service, path, modified, content string) *remoteFile {
	return &remoteFile{
		service: service, content: []byte(content), text: content,
		entry: cucm.RemoteFile{Name: path[strings.LastIndex(path, "/")+1:], AbsolutePath: path, ModifiedDate: modified, Size: int64(len(content))},
	}
}

// putPlain puts a prepared file on the fake node.
func (f *fakeRemote) putPlain(file *remoteFile) {
	f.addFile(file.service, file.entry.Name, file.entry.AbsolutePath, file.entry.ModifiedDate, file.content, file.text)
}

const (
	vosActive = "/var/log/active/audit/vos/vos-audit.log"
	appDir    = "/var/log/active/audit/AuditApp/"
)

func vosNumbered(number int) string { return fmt.Sprintf("%s.%d", vosActive, number) }

// listingDone returns the debug records of finished listings.
func listingDone(logs *logcapture.Capture) []map[string]any {
	var found []map[string]any
	for _, record := range logs.Find("listing done") {
		found = append(found, record.Attrs)
	}
	return found
}

func TestRunNode_VosRotation_FetchesOnlyTheNewRotatedFileAndNeverRefetchesRenamedOnes(t *testing.T) {
	// Catches: the bug of the task: after every rotation each retained vos-audit.log.N is
	// a new remote key and is fetched and stored again. Also: the active vos-audit.log being
	// fetched, the new .1 that is never fetched, a renamed file whose row is
	// superseded or purged, and the debug record that does not count the skipped files.
	inBubble(t, auditService, func(t *testing.T, r *rig) {
		r.remote.putPlain(newPlainFile(svcAudit, vosActive, "dA", "active A\n"))
		r.remote.putPlain(newPlainFile(svcAudit, vosNumbered(1), "d1", "content one\n"))
		r.remote.putPlain(newPlainFile(svcAudit, vosNumbered(2), "d2", "content two\n"))
		r.remote.putPlain(newPlainFile(svcAudit, vosNumbered(3), "d3", "content three\n"))
		w := r.startCoarse("n1", nil)
		settle(5 * time.Second)  // listing 1 at 0 s: first sighting
		settle(10 * time.Minute) // listing 2 at 10 min: the three rotated files are stable
		if got := r.remote.totalGets(); got != 3 {
			t.Fatalf("first start: %d downloads, want 3 (one per rotated file, none for the active file)", got)
		}
		for number, want := range map[int]string{1: "content one\n", 2: "content two\n", 3: "content three\n"} {
			row := r.only(vosNumbered(number))
			if row.Status != "stored" || string(readStored(t, r, row.RelPath)) != want {
				t.Fatalf("%s: row = %+v", vosNumbered(number), row)
			}
		}
		settle(30 * time.Minute)
		if got := r.remote.totalGets(); got != 3 {
			t.Fatalf("%d downloads after the stable listings, want still 3", got)
		}

		// Rotation: the active file becomes .1, the old .1 .2 .3 become .2 .3 .4.
		r.remote.rotate(vosActive, 10, newPlainFile(svcAudit, vosActive, "dB", "active B grows\n"))
		settle(30 * time.Minute)

		if got := r.remote.totalGets(); got != 4 {
			t.Fatalf("after the rotation: %d downloads, want 4 (only the new .1)", got)
		}
		if got := len(r.remote.getCalls(vosNumbered(1))); got != 2 {
			t.Fatalf("%s was downloaded %d times, want 2 (before and after the rotation, with other content)", vosNumbered(1), got)
		}
		if got := len(r.remote.getCalls(vosNumbered(4))); got != 0 {
			t.Fatalf("%s, the renamed .3, was downloaded %d times, want 0", vosNumbered(4), got)
		}
		if got := len(r.remote.getCalls(vosActive)); got != 0 {
			t.Fatalf("the active file was downloaded %d times, want 0", got)
		}
		if rows := r.rows(vosNumbered(4)); len(rows) != 0 {
			t.Fatalf("the renamed .4 has rows %+v, want none", rows)
		}
		if rows := r.rows(vosNumbered(2)); len(rows) != 1 || rows[0].Status != "stored" {
			t.Fatalf("%s rows = %+v, want the one stored row of the old content", vosNumbered(2), rows)
		}
		newOne := r.rows(vosNumbered(1))
		if len(newOne) != 2 || string(readStored(t, r, newOne[1].RelPath)) != "active A\n" {
			t.Fatalf("%s rows = %+v, want the old content and the content of the former active file", vosNumbered(1), newOne)
		}
		if got := r.countStatus("stored"); got != 4 {
			t.Fatalf("%d stored rows, want 4", got)
		}
		// Every listing after the rotation skips the three renamed files again, as their keys are
		// never recorded; the listings before it skipped none.
		records := listingDone(r.logs)
		if got := fmt.Sprint(records[0]["renamed"]); got != "0" {
			t.Fatalf("the first listing record says renamed = %s, want 0", got)
		}
		if got := fmt.Sprint(records[len(records)-1]["renamed"]); got != "3" {
			t.Fatalf("the last listing record says renamed = %s, want 3", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_VosRotation_ARenamedFileSurvivesTheRowPurge(t *testing.T) {
	// Catches: a full listing that skips a renamed file without refreshing the known row:
	// the retention purge then deletes the row while CUCM still lists the file, and the next
	// listing fetches it again.
	inBubble(t, func(c *config.Cluster) {
		auditService(c)
		c.ReconcileInterval = 10 * time.Minute // every listing is a full one
	}, func(t *testing.T, r *rig) {
		r.remote.putPlain(newPlainFile(svcAudit, vosNumbered(1), "d1", "content one\n"))
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		settle(10 * time.Minute)
		if row := r.only(vosNumbered(1)); row.Status != "stored" {
			t.Fatalf("row = %+v, want stored", row)
		}
		if err := r.store.MarkIngested(ctx, firstStoredID(t, r), time.Now()); err != nil {
			t.Fatal(err)
		}
		r.remote.rotate(vosActive, 10, newPlainFile(svcAudit, vosActive, "dB", "active B\n"))
		settle(10 * time.Minute) // listing: .2 is a first sighting
		settle(10 * time.Minute) // listing: .2 is stable and skipped as renamed, in a full listing
		purged, err := r.store.PurgeRows(ctx, time.Now().Add(-5*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if purged != 0 {
			t.Fatalf("PurgeRows deleted %d rows, want 0: CUCM still lists the content as %s", purged, vosNumbered(2))
		}
		_ = w.stop(t)
	})
}

// firstStoredID returns the ID of the first stored row of the rig.
func firstStoredID(t *testing.T, r *rig) int64 {
	t.Helper()
	page, err := r.store.StoredPage(ctx, 0, 10)
	if err != nil || len(page) == 0 {
		t.Fatalf("StoredPage = %+v, %v", page, err)
	}
	return page[0].ID
}

func TestRunNode_AuditApp_HoldsTheHighestNumberAndFetchesItOnceItIsNotTheNewest(t *testing.T) {
	// Catches: the growing Audit<digits>.log being fetched, a held file that is never
	// released when the next number appears, and a missing Active count in the debug record.
	inBubble(t, auditService, func(t *testing.T, r *rig) {
		for number := 25; number <= 27; number++ {
			path := fmt.Sprintf("%sAudit%08d.log", appDir, number)
			r.remote.putPlain(newPlainFile(svcAudit, path, fmt.Sprintf("m%d", number), fmt.Sprintf("audit %d\n", number)))
		}
		w := r.startCoarse("n1", nil)
		settle(5 * time.Second)
		settle(45 * time.Minute)
		if got := r.remote.totalGets(); got != 2 {
			t.Fatalf("%d downloads, want 2 (Audit25 and Audit26, not the newest)", got)
		}
		newest := appDir + "Audit00000027.log"
		if got := len(r.remote.getCalls(newest)); got != 0 {
			t.Fatalf("the newest file was downloaded %d times", got)
		}
		last := listingDone(r.logs)
		if got := fmt.Sprint(last[len(last)-1]["active"]); got != "1" {
			t.Fatalf("the last listing record says active = %s, want 1", got)
		}

		// The file rotates: 27 stops growing and 28 starts.
		r.remote.putPlain(newPlainFile(svcAudit, appDir+"Audit00000028.log", "m28", "audit 28\n"))
		settle(30 * time.Minute)
		if got := len(r.remote.getCalls(newest)); got != 1 {
			t.Fatalf("Audit27 was downloaded %d times after the next number appeared, want 1", got)
		}
		if got := len(r.remote.getCalls(appDir + "Audit00000028.log")); got != 0 {
			t.Fatalf("the new newest file was downloaded %d times", got)
		}
		if got := r.remote.totalGets(); got != 3 {
			t.Fatalf("%d downloads in all, want 3", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_DatedLog_IsHeldUntilTwoUTCDaysAfterItsDate(t *testing.T) {
	// Catches: manager.<today>.log that is fetched while it grows, a listing that does not
	// pass its clock on (the zero time would hold the newest dated file for ever), and a release
	// that happens a day too early. The bubble clock starts at 2000-01-01 00:00 UTC.
	inBubble(t, func(c *config.Cluster) {
		c.Services = []config.Service{{Name: svcTC, ListInterval: 6 * time.Hour, Priority: 3, Exclude: []string{"catalina.out"}}}
	}, func(t *testing.T, r *rig) {
		const dir = "/var/log/active/tomcat/logs/"
		r.remote.putPlain(newPlainFile(svcTC, dir+"catalina.out", "m0", "active\n"))
		r.remote.putPlain(newPlainFile(svcTC, dir+"manager.1999-12-31.log", "m1", "yesterday\n"))
		r.remote.putPlain(newPlainFile(svcTC, dir+"manager.2000-01-01.log", "m2", "today\n"))
		// Listings and the download poll are rare, so that two days of fake time stay cheap.
		w := start(r.syncer(func(d *logsync.Deps) { d.PollInterval = time.Hour }), "n1")
		settle(36 * time.Hour) // 2000-01-02 12:00 UTC
		if got := len(r.remote.getCalls(dir + "manager.1999-12-31.log")); got != 1 {
			t.Fatalf("the older dated log was downloaded %d times, want 1", got)
		}
		if got := len(r.remote.getCalls(dir + "manager.2000-01-01.log")); got != 0 {
			t.Fatalf("the newest dated log was downloaded %d times one day after its date, want 0", got)
		}
		settle(14 * time.Hour) // 2000-01-03 02:00 UTC: the listing at 00:00 is two UTC days after the date
		if got := len(r.remote.getCalls(dir + "manager.2000-01-01.log")); got != 1 {
			t.Fatalf("the dated log was downloaded %d times two days after its date, want 1", got)
		}
		if got := len(r.remote.getCalls(dir + "catalina.out")); got != 0 {
			t.Fatalf("the excluded catalina.out was downloaded %d times", got)
		}
		_ = w.stop(t)
	})
}
