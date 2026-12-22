package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestDockerfile_BufferContractLabel_NamesContract5(t *testing.T) {
	// The image says which buffer contract it writes, so that the reader side can check it with
	// docker inspect. Since contract 4 the buffer also holds live/ for growing files.
	// Catches: a contract change that does not raise the label (the reader would trust contract 3),
	// and a second or commented-out label line.
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	var labels []string
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "LABEL buffer-contract=") {
			labels = append(labels, strings.TrimSpace(line))
		}
	}
	if len(labels) != 1 || labels[0] != `LABEL buffer-contract="6"` {
		t.Fatalf("buffer-contract labels = %q, want exactly LABEL buffer-contract=\"6\"", labels)
	}
}

func TestDockerfile_SourceLabel_NamesThePublicRepository(t *testing.T) {
	// The final image points back to the public repository through the OCI source label.
	// Catches: a missing label, a label that still names a private or old repository, a second label
	// line, and a label in the build stage only (only lines after the last FROM count).
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	const want = `LABEL org.opencontainers.image.source="https://github.com/DrMxxxxx/cucm-downloader"`
	var labels []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "FROM ") {
			labels = nil
		}
		if strings.HasPrefix(line, "LABEL org.opencontainers.image.source=") {
			labels = append(labels, line)
		}
	}
	if len(labels) != 1 || labels[0] != want {
		t.Fatalf("source labels after the last FROM = %q, want exactly %s", labels, want)
	}
}

// finalStageLines returns the trimmed lines of the Dockerfile after the last FROM line, i.e. the
// image that is shipped. Lines of the build stage are not part of it.
func finalStageLines(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "FROM ") {
			lines = nil
			continue
		}
		lines = append(lines, line)
	}
	return lines
}

func TestDockerfile_FinalStage_UsesDistrolessDebian13ByDigest(t *testing.T) {
	// The shipped image is distroless static on Debian 13 (Debian 12 images are no longer updated),
	// pinned to an immutable digest so that a rebuild cannot silently pick up another base.
	// finalStageLines drops the FROM line itself, so the last FROM line is read here.
	// Catches: static-debian12, a tag-only pin without a digest, a digest of the wrong length or with
	// upper-case or non-hex characters, a different base image, and a pin only on the build stage.
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	var from string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "FROM ") {
			from = line
		}
	}
	want := regexp.MustCompile(`^FROM gcr\.io/distroless/static-debian13:nonroot@sha256:[0-9a-f]{64}$`)
	if !want.MatchString(from) {
		t.Fatalf("last FROM line = %q, want FROM gcr.io/distroless/static-debian13:nonroot@sha256:<64 lower-case hex>", from)
	}
}

func TestDockerfile_FixedOCILabels_AppearOnceWithExactValue(t *testing.T) {
	// One LABEL line per fixed key after the last FROM, with the exact value. The expected
	// lines are written out from the design, not read from the Dockerfile.
	// Catches: a missing label, a changed value, a duplicate or a label only in the build stage.
	const repo = "https://github.com/DrMxxxxx/cucm-downloader"
	cases := []struct{ key, want string }{
		{"org.opencontainers.image.title", `LABEL org.opencontainers.image.title="cucm-downloader"`},
		{"org.opencontainers.image.description", `LABEL org.opencontainers.image.description="Copies log files from Cisco Unified Communications Manager clusters to a local buffer for an Elastic Agent"`},
		{"org.opencontainers.image.source", `LABEL org.opencontainers.image.source="` + repo + `"`},
		{"org.opencontainers.image.url", `LABEL org.opencontainers.image.url="` + repo + `"`},
		{"org.opencontainers.image.documentation", `LABEL org.opencontainers.image.documentation="` + repo + `/blob/main/download/README.md"`},
		{"org.opencontainers.image.licenses", `LABEL org.opencontainers.image.licenses="Apache-2.0"`},
	}
	lines := finalStageLines(t)
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			var got []string
			for _, line := range lines {
				if strings.HasPrefix(line, "LABEL "+tc.key+"=") {
					got = append(got, line)
				}
			}
			if len(got) != 1 || got[0] != tc.want {
				t.Fatalf("labels for %s after the last FROM = %q, want exactly %s", tc.key, got, tc.want)
			}
		})
	}
}

func TestDockerfile_BufferContractLabel_StaysInFinalStage(t *testing.T) {
	// The reader checks the label on the shipped image, so it must sit after the last FROM.
	// Catches: the label moved into the build stage while another line keeps the old test green.
	var got []string
	for _, line := range finalStageLines(t) {
		if strings.HasPrefix(line, "LABEL buffer-contract=") {
			got = append(got, line)
		}
	}
	if len(got) != 1 || got[0] != `LABEL buffer-contract="6"` {
		t.Fatalf("buffer-contract labels after the last FROM = %q, want exactly LABEL buffer-contract=\"6\"", got)
	}
}

func TestDockerfile_FinalStage_HasNoVendorOrAuthorsLabel(t *testing.T) {
	// No vendor, authors or base.* labels (no NOTICE and no author decision yet).
	// Catches: a vendor or authors label added, also as a legacy MAINTAINER-style key.
	forbidden := []string{
		"org.opencontainers.image.vendor",
		"org.opencontainers.image.authors",
		"org.opencontainers.image.base.name",
		"org.opencontainers.image.base.digest",
		"maintainer",
	}
	for _, line := range finalStageLines(t) {
		if !strings.HasPrefix(line, "LABEL ") {
			continue
		}
		for _, key := range forbidden {
			if strings.Contains(strings.ToLower(line), key) {
				t.Errorf("forbidden label %q in line %q", key, line)
			}
		}
	}
}

func TestDockerfile_FinalStage_CopiesThirdPartyNoticesExactlyOnce(t *testing.T) {
	// The notices file ships at /usr/share/doc/cucm-downloader/THIRD_PARTY_NOTICES.txt.
	// Catches: the COPY missing, copied twice, copied to another path, or only in the build stage.
	const want = "COPY THIRD_PARTY_NOTICES.txt /usr/share/doc/cucm-downloader/THIRD_PARTY_NOTICES.txt"
	var got []string
	for _, line := range finalStageLines(t) {
		if strings.HasPrefix(line, "COPY ") && strings.Contains(line, "THIRD_PARTY_NOTICES.txt") {
			got = append(got, line)
		}
	}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("notices COPY lines after the last FROM = %q, want exactly %s", got, want)
	}
}
