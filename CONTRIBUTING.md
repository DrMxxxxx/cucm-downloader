# Contributing

Issues and pull requests are welcome. The project is maintained in spare time by one person, so a reply can take a while. For a larger change, open an issue first and agree on the approach. Report a security problem as described in [`SECURITY.md`](SECURITY.md), not in an issue.

## Reporting a problem

An issue should say:

- the Downloader version: the image tag, or the label `org.opencontainers.image.version` (see [Image labels](download/README.md#image-labels)),
- the CUCM version,
- the steps that trigger the problem,
- what you expected and what happened,
- the output of `status` or `probe`, with host names masked.

Do not include passwords, secret files or real log files. Replace host names and user names with placeholders such as `example.test`.

## Developer Certificate of Origin

Every commit needs a `Signed-off-by` line. The line certifies the [Developer Certificate of Origin 1.1](https://developercertificate.org) (DCO). In short, you wrote the change, or you have the right to submit it under the licence of the project.

Add the line with `git commit -s`. It uses the name and the e-mail address that you commit with, for example:

```text
Signed-off-by: Jane Doe <jane@example.test>
```

The `dco` check of the CI fails a pull request that has a commit without a `Signed-off-by` line for its author. The check compares the name and the e-mail address of the author with the sign-off lines of each commit, and ignores upper and lower case. It checks the commits of the pull request only, not merge commits and not the commits that are already on `main`.

To add the line to a commit that lacks it, run `git commit --amend -s` for the last commit. To add it to every commit of a branch, run `git rebase --signoff main`.

## Build and test

Build and test with Docker. You need no local Go installation. From the repository root, in a POSIX shell, run the Go checks:

```sh
docker run --rm \
  -v "$(pwd)/download:/src" \
  -v cucm-gomod:/go/pkg/mod -v cucm-gocache:/root/.cache/go-build \
  -w /src golang:1.26.12-alpine \
  sh -c 'apk add -q --no-cache build-base && out=$(gofmt -l .) && { [ -z "$out" ] || { echo "gofmt: $out"; exit 1; }; } && go vet ./... && go mod tidy -diff && CGO_ENABLED=1 go test -race -shuffle=on -count=1 -gcflags=modernc.org/...=-d=checkptr=0 ./...'
```

The check runs `gofmt`, `go vet`, `go mod tidy -diff` and the tests with the race detector. In Git Bash on Windows, use the settings in [Build and test](download/README.md#build-and-test).

The command above does not run the repository guards or the secret scan. The CI runs them on each pull request (see [Continuous integration](#continuous-integration)). To find a problem before you push, run `sh scripts/ci/repo-guards.sh` too. The guards check the file types, the size of each file and the private data in the tracked files. They also check that no Go file under `download/` imports `unsafe`.

After a change of `download/go.mod`, `download/go.sum` or the Go version, regenerate the notices file. See [Third-party notices](download/README.md#third-party-notices).

## Secret scan before each commit

Turn on the hook once per clone:

```sh
git config core.hooksPath .githooks
```

The hook scans the staged changes with gitleaks, a secret scanner. If neither a local gitleaks nor Docker is available, the commit stops. The details are in [Secret scan before each commit](download/README.md#secret-scan-before-each-commit).

## Continuous integration

Every pull request runs the workflow `CI`, defined in [`.github/workflows/ci.yml`](.github/workflows/ci.yml). It has two checks:

- `checks` runs the following steps in the pinned Go image. The job fails when one of them fails:
  - the repository guards, `sh scripts/ci/repo-guards.sh`, which also forbid imports of `unsafe` in the Go files under `download/`;
  - a secret scan of the full git history with gitleaks, using `.gitleaks.toml`;
  - `gofmt`, `go vet` and `go mod tidy -diff` in `download/`;
  - the notices check, `sh scripts/ci/third-party-notices.sh --check`;
  - `govulncheck`, which checks the dependencies and the Go version against the Go vulnerability database and reports only the code that is called;
  - the tests of the CI scripts, `sh scripts/ci/release-test.sh`, `sh scripts/ci/dco-check-test.sh`, `sh scripts/ci/go-test-report-test.sh` and `sh scripts/ci/install-gitleaks-test.sh`;
  - the Go tests with the race detector, run by `scripts/ci/go-test-report.sh`, which prints the failed tests, the package and test times and the CPU limits.
- `dco` checks the sign-off of each commit. See [Developer Certificate of Origin](#developer-certificate-of-origin).

A daily run on `main` also builds the image and scans it for known vulnerabilities. Pull requests do not run this scan.

To run the CI script tests on your machine, from the repository root, run:

```sh
sh scripts/ci/release-test.sh
sh scripts/ci/dco-check-test.sh
sh scripts/ci/go-test-report-test.sh
sh scripts/ci/install-gitleaks-test.sh
```

`release-test.sh` needs `git`, `jq`, `tar` and `cmp`. `dco-check-test.sh` needs `git`. `install-gitleaks-test.sh` needs `tar`, `gzip` and `sha256sum`. Each script prints one line per test and the counts. It exits with 1 when a test fails.

## Style

- Format the Go code with `gofmt`, and check it with `go vet`. Follow Effective Go and the style of the surrounding code.
- Write comments and documentation in English. A comment explains why the code is written so, not what it does.
- Tests run with `-race`, are deterministic, and never contact a real CUCM. The fake CUCM in `download/internal/cucmfake` serves the tests.
- Test data is synthetic. Use `example.test` for host names, and the documentation address ranges `192.0.2.0/24`, `198.51.100.0/24` and `203.0.113.0/24` for IP addresses. Never add real log files, SDL traces or captured CUCM responses.
- A change that a buffer reader can see needs a new contract number in [`docs/design/buffer-contract.md`](docs/design/buffer-contract.md). The buffer contract is the agreed file layout that the Downloader and the reader share.

## Pull requests

- Keep one topic in each pull request.
- Add or update the tests, and update the documentation that describes the change.
- Add a changelog entry (see below).
- Sign off every commit (see the Developer Certificate of Origin above).

## Changelog

Add one line for each user-visible change under `## [Unreleased]` in [`CHANGELOG.md`](CHANGELOG.md). Use the categories of Keep a Changelog 1.1.0: Added, Changed, Deprecated, Removed, Fixed and Security.

## Licence

Contributions are licensed under the Apache License 2.0, the licence of the project. Section 5 of [`LICENSE`](LICENSE) covers the submission of contributions.
