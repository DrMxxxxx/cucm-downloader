package errkind_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucm"
	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
	"github.com/drmxxxxx/cucm-downloader/download/internal/errkind"
	"github.com/drmxxxxx/cucm-downloader/download/internal/spool"
)

const (
	serviceName = "Cisco CallManager"
	filePath    = "/var/log/active/cm/trace/sdl/SDL001_100_000001.txt.gz"
	// node is the Publisher value of the fake cluster, so that the address checks let it through.
	node = "127.0.0.1"
)

func realClient(t *testing.T, limit int64) (*cucm.Client, *cucmfake.Server) {
	t.Helper()
	fake := cucmfake.New(t, cucmfake.Scenario{
		Username:    "user",
		Password:    "pw",
		Nodes:       []cucmfake.Node{{Name: "cucm1", Usage: "Publisher"}},
		ServiceLogs: []string{serviceName},
		Files: []cucmfake.File{{Service: serviceName, Name: "SDL001_100_000001.txt.gz",
			AbsolutePath: filePath, ModifiedDate: "Fri Nov 06 12:00:01 CET 2026", Content: []byte("x")}},
	})
	options := fake.Options()
	options.Username, options.Password = "user", "pw"
	cluster := cucmfake.LoadCluster(t, options)
	client, err := cucm.NewClient(cluster, cluster.Credentials, cucm.Limits{
		ConnectTimeout: 5 * time.Second, HeaderTimeout: 5 * time.Second, RequestTimeout: 5 * time.Second,
		StallTimeout: 5 * time.Second, DownloadTimeout: time.Minute, MaxResponseBytes: limit,
		ASTInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client, fake
}

func TestOf_RealErrors_MapToExactlyOneKind(t *testing.T) {
	// Catches: a real error of the download path that carries two sentinels, so that the check order
	// would decide between kinds. Each error comes from the real client against the fake node, or
	// from the real spool, not from a synthetic join.
	tests := []struct {
		name     string
		produce  func(t *testing.T) error
		sentinel error
		want     errkind.Kind
	}{
		{"spool too large", func(t *testing.T) error {
			store, err := spool.New(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			_, err = store.Put(
				spool.FileRef{Cluster: "c1", Node: "n1", Service: serviceName, Name: "p.txt",
					Day: time.Date(2026, 11, 6, 0, 0, 0, 0, time.UTC)},
				strings.NewReader("12345"),
				spool.PutOptions{Encoding: spool.EncodingPlain, ExpectedSourceSize: -1, MaxContentBytes: 4})
			return err
		}, spool.ErrTooLarge, errkind.TooLarge},
		{"cucm too large", func(t *testing.T) error {
			client, _ := realClient(t, 10)
			_, err := client.SelectLogFiles(context.Background(), node, serviceName, nil)
			return err
		}, cucm.ErrTooLarge, errkind.TooLarge},
		{"cucm file gone", func(t *testing.T) error {
			client, fake := realClient(t, 1<<20)
			fake.FailNext("GetOneFile", cucmfake.Failure{SOAPFault: "file not found: " + filePath})
			_, err := client.GetOneFile(context.Background(), node, filePath)
			return err
		}, cucm.ErrFileGone, errkind.FileGone},
	}
	all := []error{cucm.ErrAuth, cucm.ErrThrottled, cucm.ErrUnavailable, cucm.ErrFileGone, cucm.ErrTooLarge,
		cucm.ErrProtocol, spool.ErrNotWritable, spool.ErrInvalidName, spool.ErrSizeMismatch,
		spool.ErrOutsideRoot, spool.ErrCorrupt, spool.ErrTooLarge}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.produce(t)
			if err == nil {
				t.Fatal("no error produced")
			}
			if got := errkind.Of(err); got != test.want {
				t.Fatalf("Of(%v) = %d, want %d", err, got, test.want)
			}
			// Exactly one sentinel: the one under test.
			for _, other := range all {
				if errors.Is(err, other) != (other == test.sentinel) {
					t.Errorf("error %v: Is(%v) = %v", err, other, !(other == test.sentinel))
				}
			}
		})
	}
}
