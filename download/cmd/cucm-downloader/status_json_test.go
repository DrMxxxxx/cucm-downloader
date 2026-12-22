package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

func TestPrintReport_JSON_HasTheDocumentedKeysUnitsAndOmissions(t *testing.T) {
	// Catches: a Go field name or a camel-case key in the output, a duration in nanoseconds, a time
	// that is not RFC 3339 UTC, a zero time printed instead of left out, the milliseconds of the
	// counters leaking out, a downloads counter or a failed count in the wrong shape, and a list that
	// is null. Every value is distinct, so two swapped fields are visible. The expected JSON is
	// worked by hand: 90 minutes are 5400 seconds, 1500 ms are 1.5 seconds, 2 minutes are 120
	// seconds, 30 minutes are 1800 seconds, and 14:00 at +02:00 is 12:00 UTC.
	plusTwo := time.FixedZone("plus-two", 2*60*60)
	report := state.Report{
		GeneratedAt: time.Date(2026, 11, 6, 14, 0, 0, 0, plusTwo),
		Disk:        state.DiskStatus{Level: "ok", FreeBytes: 42, CheckedAt: time.Date(2026, 11, 6, 11, 59, 50, 0, time.UTC)},
		Sweep:       state.SweepStatus{Ingested: 1, Evicted: 2, Failed: 3, PurgedRows: 4, PrunedDirs: 5, Error: "boom"},
		Clusters: []state.ClusterReport{{
			Cluster: "c1", Pending: 1, Failed: 2, Stored: 3, Lost: 4, Ingested: 5, Evicting: 6, Evicted: 7,
			StoredBytes: 800, OldestOpenAge: 90 * time.Minute, OldestStoredAge: 1500 * time.Millisecond,
			TopologyAt: time.Date(2026, 11, 6, 9, 0, 0, 0, time.UTC), InsecureSkipVerify: true,
		}},
		Nodes: []state.NodeReport{
			{
				Cluster: "c1", Node: "n1", Usage: "Publisher", Reachable: true,
				Queue: 9, OldestSDLQueueAge: 2 * time.Minute, GapsSuspected: 3, GapsConfirmed: 1, SDLHorizon: 30 * time.Minute,
				Services:          []state.ServiceState{{Name: "Cisco CallManager", Status: 1}, {Name: "Cisco Log Partition Monitoring", Status: 0}},
				ServicesCheckedAt: time.Date(2026, 11, 6, 11, 0, 0, 0, time.UTC),
				SDLAlarm:          "warning",
				Stored:            state.Counter{Files: 11, Bytes: 12, Millis: 901},
				Lost:              state.Counter{Files: 21, Bytes: 22, Millis: 902},
				Ingested:          state.Counter{Files: 31, Bytes: 32, Millis: 903},
				Empty:             state.Counter{Files: 71, Bytes: 72, Millis: 907},
				Evicted:           state.Counter{Files: 41, Bytes: 42, Millis: 904},
				Downloads:         state.Counter{Files: 51, Bytes: 52, Millis: 905},
				Failed:            state.Counter{Files: 61, Bytes: 62, Millis: 906},
				Live: state.LiveReport{
					Files: 101, Generations: 102, Bytes: 103, Fetches: 104, FetchedBytes: 105, AppendedBytes: 106,
					GenerationsStarted: 107, Mismatches: 108, Removed: 109, Vanished: 110, Orphans: 111, Unterminated: 112, Incomplete: 113,
					Errors: []state.LiveError{{RemotePath: "/var/log/active/x.txt", Error: "size mismatch"}},
				},
			},
			{Cluster: "c1", Node: "n2", Error: "connection refused"},
		},
	}
	const want = `{
  "generated_at": "2026-11-06T12:00:00Z",
  "disk": {"level": "ok", "free_bytes": 42, "checked_at": "2026-11-06T11:59:50Z", "error": ""},
  "sweep": {"ingested": 1, "evicted": 2, "failed": 3, "purged_rows": 4, "pruned_dirs": 5, "error": "boom"},
  "clusters": [{
    "name": "c1", "insecure_skip_verify": true, "pending": 1, "failed": 2, "stored": 3, "lost": 4,
    "ingested": 5, "evicting": 6, "evicted": 7, "stored_bytes": 800,
    "oldest_open_age_seconds": 5400, "oldest_stored_age_seconds": 1.5,
    "topology_at": "2026-11-06T09:00:00Z", "topology_error": "", "pause_reason": ""
  }],
  "nodes": [
    {
      "cluster": "c1", "name": "n1", "usage": "Publisher", "reachable": true, "error": "",
      "queue_length": 9, "oldest_sdl_queue_age_seconds": 120, "sdl_alarm": "warning",
      "sdl_gaps_suspected": 3, "sdl_gaps_confirmed": 1, "sdl_horizon_seconds": 1800,
      "services": [{"name": "Cisco CallManager", "status": 1}, {"name": "Cisco Log Partition Monitoring", "status": 0}],
      "services_checked_at": "2026-11-06T11:00:00Z", "services_error": "",
      "stored": {"files": 11, "bytes": 12}, "lost": {"files": 21, "bytes": 22},
      "ingested": {"files": 31, "bytes": 32}, "empty": {"files": 71, "bytes": 72},
      "evicted": {"files": 41, "bytes": 42},
      "downloads": {"files": 51, "bytes": 52}, "failed": 61,
      "live": {
        "files": 101, "generations": 102, "bytes": 103, "fetches": 104, "fetched_bytes": 105,
        "appended_bytes": 106, "generations_started": 107, "mismatches": 108, "removed": 109,
        "vanished": 110, "orphans": 111, "unterminated": 112, "incomplete": 113,
        "errors": [{"remote_path": "/var/log/active/x.txt", "error": "size mismatch"}]
      }
    },
    {
      "cluster": "c1", "name": "n2", "usage": "", "reachable": false, "error": "connection refused",
      "queue_length": 0, "oldest_sdl_queue_age_seconds": 0, "sdl_alarm": "",
      "sdl_gaps_suspected": 0, "sdl_gaps_confirmed": 0, "sdl_horizon_seconds": 0,
      "services": [], "services_error": "",
      "stored": {"files": 0, "bytes": 0}, "lost": {"files": 0, "bytes": 0},
      "ingested": {"files": 0, "bytes": 0}, "empty": {"files": 0, "bytes": 0},
      "evicted": {"files": 0, "bytes": 0},
      "downloads": {"files": 0, "bytes": 0}, "failed": 0,
      "live": {
        "files": 0, "generations": 0, "bytes": 0, "fetches": 0, "fetched_bytes": 0,
        "appended_bytes": 0, "generations_started": 0, "mismatches": 0, "removed": 0,
        "vanished": 0, "orphans": 0, "unterminated": 0, "incomplete": 0, "errors": []
      }
    }
  ]
}`
	var out bytes.Buffer
	if err := printReport(&out, report, true); err != nil {
		t.Fatal(err)
	}
	var got, expected any
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, out.String())
	}
	if err := json.Unmarshal([]byte(want), &expected); err != nil {
		t.Fatal(err)
	}
	// Decoding into any keeps the key set, so a key that is present but should be omitted (a zero
	// time) or missing fails the comparison, and null differs from [].
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("JSON differs.\ngot:\n%s\nwant:\n%s", out.String(), want)
	}
}

func TestPrintReport_JSON_EmptyReport_IsTheExactTextWithEmptyListsAndNoTimes(t *testing.T) {
	// Catches: a zero time printed as 0001-01-01T00:00:00Z, a list printed as null, and a change of
	// the layout (two-space indent, one trailing newline) that scripts depend on.
	const want = `{
  "disk": {
    "level": "",
    "free_bytes": 0,
    "error": ""
  },
  "sweep": {
    "ingested": 0,
    "evicted": 0,
    "failed": 0,
    "purged_rows": 0,
    "pruned_dirs": 0,
    "error": ""
  },
  "clusters": [],
  "nodes": []
}
`
	var out bytes.Buffer
	if err := printReport(&out, state.Report{}, true); err != nil {
		t.Fatal(err)
	}
	if out.String() != want {
		t.Fatalf("got:\n%s\nwant:\n%s", out.String(), want)
	}
}
