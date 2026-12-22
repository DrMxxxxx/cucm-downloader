package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/drmxxxxx/cucm-downloader/download/internal/cucmfake"
)

func TestProbe_LogCollectionDenied_PrintsAccessRejectedForBothLogCollectionCalls(t *testing.T) {
	// Catches: a probe that shows the missing role of the CUCM user as "unexpected response" (the
	// operator could not tell it from a CUCM bug), the user id in the output, a probe that stops
	// at the first denied call, and a download that is tried although no file could be listed.
	server, cluster, client := probeFake(t, func(s *cucmfake.Scenario) { s.LogCollectionDenied = true })
	var out bytes.Buffer
	err := probe(ctx, &out, cluster, client, (&fakeClock{}).now)
	const hint = "not authorized to access logcollectionservice2, the CUCM user needs the role Standard SERVICEABILITY\n"
	want := "GetClusterInfoList: ok in 7ms, 2 nodes: 127.0.0.1(Publisher) cucm2(Subscriber)\n" +
		"getServiceInfoRequest: ok in 7ms, 0 hosts, 0 unmatched\n" +
		"listNodeServiceLogs: FAILED after 7ms: cucm: access rejected: listNodeServiceLogs: " + hint +
		"selectLogFiles: FAILED after 7ms: cucm: access rejected: selectLogFiles: " + hint
	if err != errProbeFailed || out.String() != want {
		t.Fatalf("err = %v\ngot:\n%swant:\n%s", err, out.String(), want)
	}
	if strings.Contains(out.String(), "axl-user") {
		t.Fatal("the output holds the user id")
	}
	if got := server.Requests("GetOneFile"); got != 0 {
		t.Fatalf("%d GetOneFile requests, want 0", got)
	}
}
