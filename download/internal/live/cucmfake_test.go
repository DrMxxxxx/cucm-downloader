package live_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
	"github.com/drmxxxxx/cucm-downloader/download/internal/live"
	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

const (
	fakeNode   = "127.0.0.1" // equals the publisher, so that the client talks to the local fake
	fakeUser   = "axl-user"
	fakeSecret = "S3cret-pw-Zq81" // synthetic test value, allowlisted in .gitleaks.toml
)

func fakeClient(t *testing.T, fake *cucmfake.Server) *cucm.Client {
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

// listedFiles returns the files of the call log service that the client sees, by absolute path.
func listedFiles(t *testing.T, client *cucm.Client) map[string]cucm.RemoteFile {
	t.Helper()
	files, err := client.SelectLogFiles(ctx, fakeNode, serviceCM, nil)
	if err != nil {
		t.Fatalf("SelectLogFiles: %v", err)
	}
	byPath := map[string]cucm.RemoteFile{}
	for _, file := range files {
		byPath[file.AbsolutePath] = file
	}
	return byPath
}

func clientFetch(client *cucm.Client, path string) live.Fetch {
	return func(c context.Context) (io.ReadCloser, error) { return client.GetOneFile(c, fakeNode, path) }
}

func TestMirror_AgainstTheFakeNode_FollowsAGrowingCallLogUntilItsClose(t *testing.T) {
	// The mirror with the real CUCM client and the fake node: a call log is listed, mirrored, grows
	// by Append (the date stays, the size changes), is closed by CloseActive (gzip under the closed
	// name) and absorbed. Expected by hand: first "L1\nL2\n" (6 bytes), then "L3\n" appended, then
	// the close with "L4" more: the live file ends as "L1\nL2\nL3\nL4\n" and the closed version is an
	// ingested row of 11 bytes. Catches: a mirror that works with its own fakes but not with the
	// bytes and sizes the client delivers (the minimum size check of a live fetch, the exact size
	// check of the closed file, the gzip decoding).
	fake := cucmfake.New(t, cucmfake.Scenario{
		Username: fakeUser, Password: fakeSecret,
		Nodes:       []cucmfake.Node{{Name: fakeNode, Usage: "Publisher"}},
		ServiceLogs: []string{serviceCM},
		Files: []cucmfake.File{{
			Service: serviceCM, Name: "calllogs_00000001.txt.gzo", AbsolutePath: callLog, ModifiedDate: "2026-11-20T10:00:00",
			Content: []byte("L1\nL2\n"),
		}},
	})
	client := fakeClient(t, fake)
	r := newRig(t, nil)
	job := func(file cucm.RemoteFile) live.Job {
		return jobOf("c1", file.AbsolutePath, file.ModifiedDate, file.Size)
	}

	file := listedFiles(t, client)[callLog]
	r.list(callLog, file.ModifiedDate, file.Size)
	outcome, err := r.mirror.Refresh(ctx, job(file), clientFetch(client, callLog), t0)
	if err != nil || outcome.Appended != 6 || outcome.Started != live.ReasonFirst {
		t.Fatalf("first Refresh = %+v, %v", outcome, err)
	}

	fake.Append(callLog, []byte("L3\n"))
	file = listedFiles(t, client)[callLog]
	if file.Size != 9 || file.ModifiedDate != "2026-11-20T10:00:00" {
		t.Fatalf("listing after Append = %+v, want size 9 and the old date", file)
	}
	r.list(callLog, file.ModifiedDate, file.Size)
	outcome, err = r.mirror.Refresh(ctx, job(file), clientFetch(client, callLog), t0.Add(time.Minute))
	if err != nil || outcome.Appended != 3 || outcome.Started != "" {
		t.Fatalf("second Refresh = %+v, %v", outcome, err)
	}

	fake.Append(callLog, []byte("L4"))
	fake.CloseActive(callLog, closedLog)
	closedListing := listedFiles(t, client)
	if _, stillActive := closedListing[callLog]; stillActive {
		t.Fatal("the active file is still listed after the close")
	}
	closedFile := closedListing[closedLog]
	if closedFile.Name != "calllogs_00000001.txt.gz" || closedFile.Size == 0 {
		t.Fatalf("closed listing = %+v", closedFile)
	}
	successorFile := state.DiscoveredFile{
		Key:     state.FileKey{Cluster: "c1", Node: "n1", RemotePath: closedLog, RemoteModified: closedFile.ModifiedDate, RemoteSize: closedFile.Size},
		Service: serviceCM, Name: closedFile.Name, Priority: 2,
	}
	outcome, err = r.mirror.Absorb(ctx, jobOf("c1", callLog, "", 0), successorFile, clientFetch(client, closedLog), storeNothing, t0.Add(2*time.Minute))
	if err != nil || !outcome.Sealed || outcome.Appended != 3 {
		t.Fatalf("Absorb = %+v, %v; want sealed after 3 appended bytes (\"L4\" and a line feed)", outcome, err)
	}
	if got := r.read(relFirst); got != "L1\nL2\nL3\nL4\n" {
		t.Fatalf("live file = %q", got)
	}
	row := r.query(`SELECT status, COALESCE(rel_path, '-') FROM files WHERE remote_path = ?`, closedLog)
	if len(row) != 1 || row[0] != "pending|-" {
		t.Fatalf("closed row = %v", row)
	}
	r.noTemporaryFiles()
}

func TestMirror_AgainstTheFakeNode_RewrittenFileStartsANewGeneration(t *testing.T) {
	// ReplaceFile rewrites the content under the same path with another date. Catches: a mirror that
	// misses the rewrite because the real client delivers bytes that the fakes of the other tests did
	// not.
	fake := cucmfake.New(t, cucmfake.Scenario{
		Username: fakeUser, Password: fakeSecret,
		Nodes:       []cucmfake.Node{{Name: fakeNode, Usage: "Publisher"}},
		ServiceLogs: []string{serviceCM},
		Files: []cucmfake.File{{
			Service: serviceCM, Name: "calllogs_00000001.txt.gzo", AbsolutePath: callLog, ModifiedDate: "d1", Content: []byte("L1\nL2\n"),
		}},
	})
	client := fakeClient(t, fake)
	r := newRig(t, nil)
	file := listedFiles(t, client)[callLog]
	r.list(callLog, file.ModifiedDate, file.Size)
	if _, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, file.ModifiedDate, file.Size), clientFetch(client, callLog), t0); err != nil {
		t.Fatal(err)
	}
	fake.ReplaceFile(cucmfake.File{Service: serviceCM, Name: "calllogs_00000001.txt.gzo", AbsolutePath: callLog, ModifiedDate: "d2", Content: []byte("N1\nN2\nN3\n")})
	file = listedFiles(t, client)[callLog]
	r.list(callLog, file.ModifiedDate, file.Size)
	outcome, err := r.mirror.Refresh(ctx, jobOf("c1", callLog, file.ModifiedDate, file.Size), clientFetch(client, callLog), t0.Add(time.Minute))
	if err != nil || outcome.Started != live.ReasonRewritten || outcome.Appended != 9 {
		t.Fatalf("Refresh = %+v, %v; want a rewrite with 9 bytes", outcome, err)
	}
	if got := r.read(relFirst); got != "L1\nL2\n" {
		t.Fatalf("old generation = %q, want it untouched", got)
	}
}
