package logsync_test

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/logsync"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

// This file checks buffer contract 3 (files stored decompressed) through the Syncer, with the real
// spool and the real state store. Expected values are built by hand: the gzip bytes come from gz of
// a known text, and the stored file must equal that text.

// contractTwoFiles stores like the image of contract 2 did: the bytes of the source, unchanged, under
// the listed name. It makes the state that an upgrade finds in the buffer and the database.
type contractTwoFiles struct{ files *spool.Spool }

func (c contractTwoFiles) Put(ref spool.FileRef, src io.Reader, o spool.PutOptions) (spool.Stored, error) {
	o.Encoding = spool.EncodingPlain
	return c.files.Put(ref, src, o)
}

func TestRunNode_FileStoredUnderContractTwo_IsNotFetchedNorStoredAgainAfterTheSwitch(t *testing.T) {
	// Identity is the remote key, so a file that is stored in any form is never discovered
	// again. Run one: a contract 2 worker stores the gzip bytes as x.txt.gz. Run two: the worker of
	// contract 3 sees the same listing, also in a full reconcile listing.
	// Catches: a second download of the file after the upgrade (no migration or marker exists), a
	// decoded x.txt that appears beside the old x.txt.gz, a row that changes, and a stored .gz file
	// that is touched.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		file := r.remote.add(svcCM, "x.txt.gz", "/trace/x.txt.gz", "m1", "old image content\n")
		old := start(r.syncer(func(d *logsync.Deps) { d.Files = contractTwoFiles{files: r.spool} }), "n1")
		settle(5 * time.Second)
		before := r.only("/trace/x.txt.gz")
		if before.Status != "stored" || !strings.HasSuffix(before.RelPath, "/x.txt.gz") {
			t.Fatalf("row = %+v, want stored as x.txt.gz by the contract 2 stand-in", before)
		}
		if got := readStored(t, r, before.RelPath); !bytes.Equal(got, file.content) {
			t.Fatal("test bug: the contract 2 stand-in did not store the gzip bytes")
		}
		_ = old.stop(t)

		now := start(r.syncer(nil), "n1")
		settle(16 * time.Minute) // several windowed listings and one full reconcile (15 min)
		if after := r.only("/trace/x.txt.gz"); after != before {
			t.Fatalf("row changed from %+v to %+v", before, after)
		}
		if got := len(r.remote.getCalls("/trace/x.txt.gz")); got != 1 {
			t.Fatalf("%d downloads, want only the one of contract 2", got)
		}
		if disk := r.filesOnDisk(); len(disk) != 1 || disk[0] != before.RelPath {
			t.Fatalf("files on disk = %v, want only %s", disk, before.RelPath)
		}
		if got := readStored(t, r, before.RelPath); !bytes.Equal(got, file.content) {
			t.Fatal("the contract 2 file was changed")
		}
		_ = now.stop(t)
	})
}

func TestRunNode_StoredClosedFile_IsNotDownloadedAgainOnRelisting(t *testing.T) {
	// Catches: a stored row that Discover resurrects at later listings or at the full listing, which
	// would fetch the file again (and, with decoded storage, reuse it, hiding the waste).
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.addSDL(1)
		w := r.startCoarse("n1", nil)
		settle(16 * time.Minute)
		if got := len(r.remote.getCalls(sdlPath(1))); got != 1 {
			t.Fatalf("%d downloads over 16 minutes, want 1", got)
		}
		if row := r.only(sdlPath(1)); row.Status != "stored" {
			t.Fatalf("row = %+v", row)
		}
		if got := len(r.remote.listCalls()); got < 10 {
			t.Fatalf("test bug: only %d listings, the file was not relisted", got)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_UpperCaseGZName_IsStoredAsItIsUnderItsName(t *testing.T) {
	// Only a lower-case .gz is decompressed, because only that is a closed CUCM file. A name
	// with .GZ is another class of file, fetched after two identical listings, and stored unchanged,
	// even if its bytes happen to be gzip.
	// Catches: a case-insensitive suffix test that decompresses it, and a name that loses the suffix.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		packed := gz("looks packed but is stored as it is\n")
		r.remote.addBytes(svcCM, "X.txt.GZ", "/trace/X.txt.GZ", "m1", packed)
		w := start(r.syncer(nil), "n1")
		settle(3 * time.Minute) // two identical listings are needed
		row := r.only("/trace/X.txt.GZ")
		if row.Status != "stored" || !strings.HasSuffix(row.RelPath, "/X.txt.GZ") {
			t.Fatalf("row = %+v, want stored under X.txt.GZ", row)
		}
		if got := readStored(t, r, row.RelPath); !bytes.Equal(got, packed) {
			t.Fatalf("stored %d bytes, want the %d bytes of the source unchanged", len(got), len(packed))
		}
		_ = w.stop(t)
	})
}

func TestRunNode_ConcatenatedGzipMembers_AreStoredDecodedAndCounted(t *testing.T) {
	// Catches: a second member lost on the real path from the node to the buffer, and the counters
	// counting the gzip bytes.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		packed := append(gz("first member\n"), gz("second member\n")...)
		r.remote.addBytes(svcCM, "m.txt.gz", "/trace/m.txt.gz", "m1", packed)
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		row := r.only("/trace/m.txt.gz")
		const want = "first member\nsecond member\n"
		if row.Status != "stored" || string(readStored(t, r, row.RelPath)) != want {
			t.Fatalf("row = %+v, want stored with %q", row, want)
		}
		if node := r.report().Nodes[0]; node.Stored.Bytes != int64(len(want)) || node.Downloads.Bytes != int64(len(want)) {
			t.Fatalf("node report = %+v, want %d bytes stored and counted", node, len(want))
		}
		_ = w.stop(t)
	})
}

func TestRunNode_GzipOfEmptyContent_IsNotStoredAndIsRecordedAsHandled(t *testing.T) {
	// Contract 6, section 3: a valid gzip of nothing is an empty log, not a corrupt file, so it is not
	// retried; but the buffer holds no file of 0 bytes, so it is not stored either. It is recorded as
	// ingested, with no path, and counted as empty.
	// Catches: an empty decode result treated as a failure (an attempt, then lost after retries), an
	// empty file in logs/ (contract 5 behaviour), and a row that stays pending.
	inBubble(t, nil, func(t *testing.T, r *rig) {
		r.remote.addBytes(svcCM, "e.txt.gz", "/trace/e.txt.gz", "m1", gz(""))
		w := start(r.syncer(nil), "n1")
		settle(5 * time.Second)
		if got := r.only("/trace/e.txt.gz"); got != (row{Status: "ingested"}) {
			t.Fatalf("row = %+v, want ingested with 0 attempts and no path", got)
		}
		if disk := r.filesOnDisk(); len(disk) != 0 {
			t.Fatalf("files on disk = %v, want none", disk)
		}
		if node := nodeOf(r); node.Empty.Files != 1 || node.Stored.Files != 0 {
			t.Fatalf("node counters empty %+v stored %+v, want empty 1 and stored 0", node.Empty, node.Stored)
		}
		_ = w.stop(t)
	})
}

func TestRunNode_BrokenGzipUnderAGzName_CountsOneAttemptIsNotLostAndLeavesNoFile(t *testing.T) {
	// A source that is no valid gzip is a failed file attempt, like a corrupt download before.
	// It is not lost at once and not retried at full speed, and nothing becomes visible.
	// Catches: a bad source stored as it is, a bad source marked lost at once, and a bad source that
	// counts no attempt (it would be fetched for ever), and a temporary file left behind.
	good := gz("one\n")
	cases := map[string][]byte{
		"empty-source":     {},
		"trailing-garbage": append(bytes.Clone(good), []byte("garbage")...),
		"plain-text":       []byte("one\n"),
		"cut-member":       good[:len(good)-4],
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			inBubble(t, nil, func(t *testing.T, r *rig) {
				r.remote.addBytes(svcCM, "b.txt.gz", "/trace/b.txt.gz", "m1", content)
				w := start(r.syncer(nil), "n1")
				settle(5 * time.Second)
				row := r.only("/trace/b.txt.gz")
				if row.Status != "failed" || row.Attempts != 1 || row.LostReason != "" {
					t.Fatalf("row = %+v, want failed with 1 attempt and no lost reason", row)
				}
				if disk := r.filesOnDisk(); len(disk) != 0 {
					t.Fatalf("files on disk after a failed decode: %v", disk)
				}
				_ = w.stop(t)
			})
		})
	}
}
