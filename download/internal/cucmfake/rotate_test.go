package cucmfake_test

import (
	"context"
	"fmt"
	"io"
	"maps"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

var ctx = context.Background()

const (
	auditService = "Cisco Audit Logs"
	auditDir     = "/var/log/active/audit/vos/"
	activeAudit  = auditDir + "vos-audit.log"
	rotationNode = "127.0.0.1" // equals the publisher, so that the client talks to the local fake
)

// version is what a client sees of one file: the listed entry and the downloaded content.
type version struct {
	Name     string
	Modified string
	Content  string
}

func rotationFile(path, modified, content string) cucmfake.File {
	return cucmfake.File{
		Service: auditService, Name: path[len(auditDir):], AbsolutePath: path, ModifiedDate: modified, Content: []byte(content),
	}
}

func rotationClient(t *testing.T, fake *cucmfake.Server) *cucm.Client {
	t.Helper()
	cluster := cucmfake.LoadCluster(t, fake.Options())
	limits := cucm.Limits{
		ConnectTimeout: 5 * time.Second, HeaderTimeout: 5 * time.Second, RequestTimeout: 5 * time.Second,
		StallTimeout: 5 * time.Second, DownloadTimeout: time.Minute, MaxResponseBytes: 1 << 20, ASTInterval: time.Millisecond,
	}
	client, err := cucm.NewClient(cluster, cluster.Credentials, limits)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client
}

// versions lists a service through the real client and downloads every file, by absolute path.
func versions(t *testing.T, fake *cucmfake.Server, service string) map[string]version {
	t.Helper()
	client := rotationClient(t, fake)
	listed, err := client.SelectLogFiles(ctx, rotationNode, service, nil)
	if err != nil {
		t.Fatalf("SelectLogFiles: %v", err)
	}
	found := make(map[string]version, len(listed))
	for _, file := range listed {
		if _, twice := found[file.AbsolutePath]; twice {
			t.Fatalf("%s is listed twice", file.AbsolutePath)
		}
		body, err := client.GetOneFile(ctx, rotationNode, file.AbsolutePath)
		if err != nil {
			t.Fatalf("GetOneFile %s: %v", file.AbsolutePath, err)
		}
		data, err := io.ReadAll(body)
		_ = body.Close()
		if err != nil {
			t.Fatalf("reading %s: %v", file.AbsolutePath, err)
		}
		if file.Size != int64(len(data)) {
			t.Fatalf("%s is listed with size %d but delivers %d bytes", file.AbsolutePath, file.Size, len(data))
		}
		found[file.AbsolutePath] = version{Name: file.Name, Modified: file.ModifiedDate, Content: string(data)}
	}
	return found
}

func versionOf(path, modified, content string) version {
	return version{Name: path[len(auditDir):], Modified: modified, Content: content}
}

func newRotationFake(t *testing.T, files ...cucmfake.File) *cucmfake.Server {
	t.Helper()
	return cucmfake.New(t, cucmfake.Scenario{
		Username: user, Password: password,
		Nodes:       []cucmfake.Node{{Name: rotationNode, Usage: "Publisher"}},
		ServiceLogs: []string{auditService},
		Files:       files,
	})
}

func TestRotate_NumberedFiles_MoveUpByOneAndKeepTheirDateAndContent(t *testing.T) {
	// Catches: a rotation that changes modifiedDate or content of a renamed file (CUCM keeps both
	// across the rename, which is the premise of the rotation rule), a name that does not follow the path, a
	// missing .1, and a new active file that is not stored.
	fake := newRotationFake(t,
		rotationFile(activeAudit, "dA", "active before"),
		rotationFile(activeAudit+".1", "d1", "one"),
		rotationFile(activeAudit+".2", "d2", "two"),
		rotationFile(activeAudit+".3", "d3", "three"),
	)
	fake.Rotate(activeAudit, 10, rotationFile(activeAudit, "dN", "active after"))
	want := map[string]version{
		activeAudit:        versionOf(activeAudit, "dN", "active after"),
		activeAudit + ".1": versionOf(activeAudit+".1", "dA", "active before"),
		activeAudit + ".2": versionOf(activeAudit+".2", "d1", "one"),
		activeAudit + ".3": versionOf(activeAudit+".3", "d2", "two"),
		activeAudit + ".4": versionOf(activeAudit+".4", "d3", "three"),
	}
	if got := versions(t, fake, auditService); !maps.Equal(got, want) {
		t.Fatalf("after Rotate:\n got %+v\nwant %+v", got, want)
	}
}

func TestRotate_KeepLimit_DropsFilesWhoseNewNumberExceedsIt(t *testing.T) {
	// Catches: an off-by-one at the keep limit (n-1, n, n+1 files) and a dropped file that is
	// listed or downloadable after the rotation.
	cases := []struct {
		name     string
		existing int
		keep     int
		wantNums []int // the numbers that exist afterwards, with the content of the old number minus one
	}{
		{"below-the-limit", 2, 4, []int{1, 2, 3}},
		{"exactly-at-the-limit", 3, 4, []int{1, 2, 3, 4}},
		{"one-over-the-limit", 3, 3, []int{1, 2, 3}},
		{"keep-one", 2, 1, []int{1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			files := []cucmfake.File{rotationFile(activeAudit, "dA", "active before")}
			for number := 1; number <= c.existing; number++ {
				files = append(files, rotationFile(fmt.Sprintf("%s.%d", activeAudit, number), fmt.Sprintf("d%d", number), fmt.Sprintf("content %d", number)))
			}
			fake := newRotationFake(t, files...)
			fake.Rotate(activeAudit, c.keep, rotationFile(activeAudit, "dN", "active after"))
			want := map[string]version{activeAudit: versionOf(activeAudit, "dN", "active after")}
			for _, number := range c.wantNums {
				path := fmt.Sprintf("%s.%d", activeAudit, number)
				if number == 1 {
					want[path] = versionOf(path, "dA", "active before")
					continue
				}
				want[path] = versionOf(path, fmt.Sprintf("d%d", number-1), fmt.Sprintf("content %d", number-1))
			}
			if got := versions(t, fake, auditService); !maps.Equal(got, want) {
				t.Fatalf("after Rotate:\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

func TestRotate_TwoDigitNumbers_AreCountedNumericallyAndInAnyScenarioOrder(t *testing.T) {
	// Catches: a string comparison of the numbers (.10 below .9), a rename that collides with a
	// file that was not renamed yet, and an order of the scenario that matters.
	orders := map[string][]string{
		"ascending":  {"1", "9", "10"},
		"descending": {"10", "9", "1"},
	}
	for name, order := range orders {
		t.Run(name, func(t *testing.T) {
			var files []cucmfake.File
			for _, number := range order {
				files = append(files, rotationFile(activeAudit+"."+number, "d"+number, "content "+number))
			}
			fake := newRotationFake(t, files...)
			fake.Rotate(activeAudit, 99, rotationFile(activeAudit, "dN", "active after"))
			want := map[string]version{
				activeAudit:         versionOf(activeAudit, "dN", "active after"),
				activeAudit + ".2":  versionOf(activeAudit+".2", "d1", "content 1"),
				activeAudit + ".10": versionOf(activeAudit+".10", "d9", "content 9"),
				activeAudit + ".11": versionOf(activeAudit+".11", "d10", "content 10"),
			}
			if got := versions(t, fake, auditService); !maps.Equal(got, want) {
				t.Fatalf("after Rotate:\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

func TestRotate_Twice_ShiftsEveryFileByTwo(t *testing.T) {
	// Catches: a rotation that does not leave the server ready for the next one (the new active
	// file must be the file that becomes .1).
	fake := newRotationFake(t,
		rotationFile(activeAudit, "d0", "gen0"),
		rotationFile(activeAudit+".1", "dx", "genx"),
	)
	fake.Rotate(activeAudit, 10, rotationFile(activeAudit, "d1", "gen1"))
	fake.Rotate(activeAudit, 10, rotationFile(activeAudit, "d2", "gen2"))
	want := map[string]version{
		activeAudit:        versionOf(activeAudit, "d2", "gen2"),
		activeAudit + ".1": versionOf(activeAudit+".1", "d1", "gen1"),
		activeAudit + ".2": versionOf(activeAudit+".2", "d0", "gen0"),
		activeAudit + ".3": versionOf(activeAudit+".3", "dx", "genx"),
	}
	if got := versions(t, fake, auditService); !maps.Equal(got, want) {
		t.Fatalf("after two rotations:\n got %+v\nwant %+v", got, want)
	}
}

func TestRotate_LeavesOtherFilesAlone(t *testing.T) {
	// Catches: a prefix match that is too wide: a file that only looks like a rotated copy
	// (.bak, a number followed by letters, another base, no dot) must not be renamed or dropped.
	other := auditDir + "other.log"
	fake := newRotationFake(t,
		rotationFile(activeAudit, "dA", "active before"),
		rotationFile(activeAudit+".1", "d1", "one"),
		rotationFile(activeAudit+".bak", "db", "bak"),
		rotationFile(activeAudit+".1x", "dx", "one x"),
		rotationFile(activeAudit+"2", "d2", "no dot"),
		rotationFile(other, "do", "other"),
		rotationFile(other+".1", "do1", "other one"),
	)
	fake.Rotate(activeAudit, 10, rotationFile(activeAudit, "dN", "active after"))
	want := map[string]version{
		activeAudit:          versionOf(activeAudit, "dN", "active after"),
		activeAudit + ".1":   versionOf(activeAudit+".1", "dA", "active before"),
		activeAudit + ".2":   versionOf(activeAudit+".2", "d1", "one"),
		activeAudit + ".bak": versionOf(activeAudit+".bak", "db", "bak"),
		activeAudit + ".1x":  versionOf(activeAudit+".1x", "dx", "one x"),
		activeAudit + "2":    versionOf(activeAudit+"2", "d2", "no dot"),
		other:                versionOf(other, "do", "other"),
		other + ".1":         versionOf(other+".1", "do1", "other one"),
	}
	if got := versions(t, fake, auditService); !maps.Equal(got, want) {
		t.Fatalf("after Rotate:\n got %+v\nwant %+v", got, want)
	}
}

func TestRotate_SignedNumber_IsNoRotatedFile(t *testing.T) {
	// Catches: strconv.Atoi accepting "+5": the file activePath.+5 is no
	// numbered copy, so Rotate must leave it where it is instead of renaming it to .6.
	fake := newRotationFake(t,
		rotationFile(activeAudit, "dA", "active before"),
		rotationFile(activeAudit+".+5", "dp", "signed"),
	)
	fake.Rotate(activeAudit, 10, rotationFile(activeAudit, "dN", "active after"))
	want := map[string]version{
		activeAudit:         versionOf(activeAudit, "dN", "active after"),
		activeAudit + ".1":  versionOf(activeAudit+".1", "dA", "active before"),
		activeAudit + ".+5": versionOf(activeAudit+".+5", "dp", "signed"),
	}
	if got := versions(t, fake, auditService); !maps.Equal(got, want) {
		t.Fatalf("after Rotate:\n got %+v\nwant %+v", got, want)
	}
}

func TestRotate_WithoutAnActiveFile_StoresTheNewOneAndStillShiftsTheRotatedFiles(t *testing.T) {
	// Catches: a crash or a lost new file when the scenario holds no active file yet.
	fake := newRotationFake(t, rotationFile(activeAudit+".1", "d1", "one"))
	fake.Rotate(activeAudit, 10, rotationFile(activeAudit, "dN", "active after"))
	want := map[string]version{
		activeAudit:        versionOf(activeAudit, "dN", "active after"),
		activeAudit + ".2": versionOf(activeAudit+".2", "d1", "one"),
	}
	if got := versions(t, fake, auditService); !maps.Equal(got, want) {
		t.Fatalf("after Rotate:\n got %+v\nwant %+v", got, want)
	}
}

func TestRotate_NewActiveFile_IsCopiedSoLaterChangesByTheCallerDoNotLeakIn(t *testing.T) {
	// Catches: a Content slice that the server shares with the test, as New does not do either.
	content := []byte("active after")
	fake := newRotationFake(t, rotationFile(activeAudit, "dA", "active before"))
	active := rotationFile(activeAudit, "dN", "")
	active.Content = content
	fake.Rotate(activeAudit, 10, active)
	content[0] = 'X'
	if got := versions(t, fake, auditService)[activeAudit]; got.Content != "active after" {
		t.Fatalf("content = %q, want the content at the time of the call", got.Content)
	}
}

// stopped is the panic value of failingTB, which ends the test body like FailNow does.
type stopped struct{ message string }

// failingTB records Fatalf instead of ending the test, so that the failure paths of the fake can
// be tested.
type failingTB struct {
	testing.TB
}

func (f failingTB) Fatalf(format string, args ...any) {
	panic(stopped{fmt.Sprintf(format, args...)})
}

// fatalOf returns the Fatalf message of fn, or "" if fn returns normally.
func fatalOf(fn func()) (message string) {
	defer func() {
		if recovered := recover(); recovered != nil {
			stop, ok := recovered.(stopped)
			if !ok {
				panic(recovered)
			}
			message = stop.message
		}
	}()
	fn()
	return ""
}

func TestRotate_InvalidArguments_FailTheTestAndChangeNothing(t *testing.T) {
	// Catches: a keep below 1 or an active file of another path that is accepted, which
	// would drop every rotated file or store a file under a path nobody asked for.
	cases := []struct {
		name   string
		keep   int
		active cucmfake.File
		want   string
	}{
		{"keep-zero", 0, rotationFile(activeAudit, "dN", "x"), "cucmfake: Rotate keep 0 is below 1"},
		{"keep-negative", -3, rotationFile(activeAudit, "dN", "x"), "cucmfake: Rotate keep -3 is below 1"},
		{"another-active-path", 5, rotationFile(auditDir+"other.log", "dN", "x"),
			`cucmfake: Rotate active path "` + auditDir + `other.log" differs from "` + activeAudit + `"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := cucmfake.New(failingTB{t}, cucmfake.Scenario{
				Username: user, Password: password,
				Nodes: []cucmfake.Node{{Name: rotationNode, Usage: "Publisher"}}, ServiceLogs: []string{auditService},
				Files: []cucmfake.File{rotationFile(activeAudit, "dA", "active before"), rotationFile(activeAudit+".1", "d1", "one")},
			})
			if got := fatalOf(func() { fake.Rotate(activeAudit, c.keep, c.active) }); got != c.want {
				t.Fatalf("Fatalf message = %q, want %q", got, c.want)
			}
			want := map[string]version{
				activeAudit:        versionOf(activeAudit, "dA", "active before"),
				activeAudit + ".1": versionOf(activeAudit+".1", "d1", "one"),
			}
			if got := versions(t, fake, auditService); !maps.Equal(got, want) {
				t.Fatalf("the scenario changed:\n got %+v\nwant %+v", got, want)
			}
		})
	}
}
