# Changelog

All notable changes to the CUCM Downloader are listed here, newest first. The format follows Keep a Changelog 1.1.0. "Buffer contract" is the agreed layout of the files in the buffer, specified in [`docs/design/buffer-contract.md`](docs/design/buffer-contract.md). `AD<n>` numbers in older entries refer to design decisions that are not published. Versions before 0.9.0 were internal and not published.

## [0.9.0] - 2026-12-22

Buffer contract 6. Image label `buffer-contract="6"`.

### Upgrade notes

- Deploy the Downloader and the Elastic integration together. With this contract the Elastic integration `cucm` reads `logs/` with path file identity (`file_identity.path`, and the fingerprint off). A reader that still uses the fingerprint can skip a file whose first 1024 bytes equal those of another file.
- Empty files are no longer stored in `logs/`. A file of 0 bytes, and a valid gzip of empty content, is recorded as handled and counted in the node counter `empty`. An empty file stored under contract 5 stays until its reader deletes it or `buffer_max_age` removes it.
- A stored path that the state still records is never used for other content. A later version with other content gets a `~<sha8>` suffix more often, for example `catalina~<sha8>.out`. Readers must match the extension with a glob, not the bare name.
- The state database moves to schema 7 on the first start. The migration adds the index `files_rel_path` and is forward only: after the upgrade, an older version cannot open the database.
- A configuration that still sets `live_reader_confirmed` no longer starts. The service exits with 78 and reports `clusters[N].live_reader_confirmed: unknown key`. Delete the key.
- A configuration with a `list_interval` below `10s` or a `reconcile_interval` below `60s` no longer starts. Raise the value.
- A configuration in which `data_dir` and `state_dir` are equal or nested no longer starts. Use two separate directories.
- Only one service may use a state directory. A second `run` on the same `state_dir` exits with 78 while the first one holds `service.lock`.

### Added

- Top-level key `log_level` (`debug`, `info`, `warn` or `error`, default `info`). It sets the lowest level of the JSON log of `run` and `capture`.
- `run` holds the lock file `service.lock` in `state_dir` while it runs. A second service on the same state directory exits with 78 before it touches the buffer. The commands `status`, `health`, `probe` and `capture` take no lock.
- The layout of `status --json` is documented in [`download/README.md`](download/README.md#json-output).
- The Apache License 2.0 is in the file `LICENSE`. The text is the standard text without changes, and no copyright holder is named yet.
- Third-party notices in `download/THIRD_PARTY_NOTICES.txt`: the licence texts of the Go toolchain and of every Go module that the release binary links. CI fails when the file is out of date. The image carries it at `/usr/share/doc/cucm-downloader/THIRD_PARTY_NOTICES.txt`.
- OCI image labels: `title`, `description`, `url`, `documentation` and `licenses` are fixed in the Dockerfile. `version`, `revision` and `created` are set at build time by the release workflow. Before the push, the workflow checks the labels and the notices file of the built image.
- Vulnerability scan of the image with Trivy 0.77.0, before the push of a release and once a day on the default branch. A file `.trivyignore.yaml` accepts findings, each with a reason and an expiry date.
- `SECURITY.md`: how to report a vulnerability through GitHub private vulnerability reporting, the scope, and advice for running the service safely.
- `CONTRIBUTING.md`: the Developer Certificate of Origin sign-off, build and test with Docker, the style rules and the changelog rule.
- GitHub CI (`.github/workflows/ci.yml`) on every pull request and every push to `main`: format, vet, module check, repository guards, secret scan of the full history, notices check, vulnerability check, tests of the CI scripts and tests with the race detector. A daily run also scans the image.
- Release workflow (`.github/workflows/release.yml`): a tag `v<major>.<minor>.<patch>` builds the image for `linux/amd64`, checks its labels and notices file, scans it and pushes it to Docker Hub as `docker.io/drmxxxxx/cucm-downloader:<version>`. There is no `latest` tag, and a version that is already on Docker Hub is never overwritten. The GitHub release gives the digest reference.
- DCO check for pull requests: a pull request fails when a commit has no `Signed-off-by` line for its author.
- Live file end check: when the Downloader removes a live file that ends without a line feed, it logs WARN `live file ended with an incomplete line` and counts it in the node counter `live_incomplete` (metric `incomplete` in the `live` object, `incomplete` in `status --json`). A file whose end cannot be checked is logged as `live file end not checked` and is not counted.
- Node counter `empty`: the number of files of 0 bytes that were recorded as handled and not stored, with the bytes 0. Shown as `empty` in the node metrics and in `status --json`. The service logs INFO `empty file not stored` for each one.

### Changed

- `status --json` has the node key `empty` (`files` and `bytes`) and the live key `incomplete`. An empty file is counted in both `ingested` and `empty`.
- A stored path is not reused for other content while the state records it. The producer uses the next collision suffix instead, and the same bytes may still use the path again.
- `README.md` is now the guide for outside users (run the image or build from source, connect a cluster, the CUCM account, compatibility and known limits). `download/README.md` is the reference.
- The Go module path is now `github.com/drmxxxxx/cucm-downloader/download`.
- `deploy/compose.yaml` names the image `docker.io/drmxxxxx/cucm-downloader:<version>`, and `docker compose up -d --build` still builds it from `download/`.
- The image carries the label `org.opencontainers.image.source` pointing at the public repository.
- The CI scripts (`repo-guards.sh`, `third-party-notices.sh`, `scan-image.sh`) are in `scripts/ci/`.
- CI: the race tests run through `scripts/ci/go-test-report.sh`, which prints failed tests, package times and the runner's CPU limits. checkptr is off for the pure-Go SQLite (`modernc.org/...`), and a repository guard forbids `unsafe` in our module.
- CI: gitleaks is installed from the pinned release binary (`scripts/ci/install-gitleaks.sh`, version and SHA-256 checked before unpacking) instead of `go install`, which saves about a minute per run.
- The image is now based on the distroless image for Debian 13 (`gcr.io/distroless/static-debian13:nonroot`, pinned by digest) instead of Debian 12. It still runs as UID and GID 65532.
- `status --json` prints its own output type: snake_case keys, durations in seconds in keys named `*_seconds`, times in RFC 3339 UTC (left out when not set), and lists as `[]` when empty. Scripts that parse the earlier output must be updated.
- `list_interval` must be at least `10s` and `reconcile_interval` at least `60s`. Before, only a positive value was required.
- `data_dir` and `state_dir` must not be equal or nested in either direction.
- The incident capture is marked experimental in the usage text and in `download/README.md`.

### Removed

- The per-cluster key `live_reader_confirmed`, with its code, its deprecation warning and its tests. See the upgrade notes.

### Fixed

- A restart during the 15-minute pause after a rejected login no longer cancels the pause, so a restart loop cannot lock the CUCM account. Shutdown no longer logs spurious topology warnings.

### Security

- Built with Go 1.26.12, which fixes GO-2026-7052, GO-2026-7049 and GO-2026-7051 in `net/http`.
- The release image is scanned before the push. A fixable HIGH or CRITICAL finding that the allowlist does not accept stops the release. Findings without a fix are reported only.
- Inline `gitleaks:allow` comments have no effect. Each exception to the secret scan is an exact-value entry in `.gitleaks.toml`.
- A symbolic link planted in the buffer can no longer redirect stored files outside it. A file whose name is taken by a link is stored under a different name.

## [0.8.0] - 2026-11-24

Buffer contract 5. Image label `buffer-contract="5"`.

### Upgrade notes

- Database schema 6 drops `files.merged_into` and the table `files_merged`. The migration is forward only: after the upgrade, an older version cannot open the database.
- The per-cluster key `live_reader_confirmed` is deprecated and has no effect. The service logs one WARN per cluster that sets it. Remove the key. `live_include` alone switches the live mode on.

### Added

- Audit stamp `~a`: a file whose first line is an application audit header `HH:MM:SS.mmm HDR|MM/DD/YYYY` gets `~a<YYYYMMDD>T<HHMMSSmmm>` in its stored name, plus one `_<hex offset>-<days>` entry per day change. `~h` has priority, the collision suffix follows the map, and the name stays at most 190 bytes. See section 2.3, rules 4.7 and 4.8 and examples A1 to A7 of the contract.
- A closed call log that ends without a line feed is logged once (INFO) and counted (`live_unterminated`, metric `unterminated`).

### Changed

- Every closed call log is fetched once and stored in full in `logs/`. The live copy still gets the remaining lines and is sealed. `live/` is a preview, `logs/` is the store of record. A reader of both areas sees the lines of such a call log twice and removes the repeats (contract 7.6 and 7.7).
- Merged files no longer appear in the report and the metrics.
- The YAML library is `go.yaml.in/yaml/v3` v3.0.6. It replaces `gopkg.in/yaml.v3`, which is archived upstream.

## [0.7.0] - 2026-11-24

No change to the buffer layout. Buffer contract stays 4.

### Added

- Per-cluster key `live_reader_confirmed` (default `false`). While it is `false`, `live_include` is dropped for the cluster, nothing is mirrored to `live/`, and closed call logs go to `logs/`. The service logs one ERROR per cluster at start. `true` without any `live_include` is rejected. Superseded in 0.8.0.

### Changed

- Faster reporting: the counts for the metrics come from trigger-maintained tables and partial indexes instead of a scan of the whole `files` table (schema 5).
- The `node_overrides` lookup is case-insensitive.
- SOAP and AST bodies are streamed and parsed once. The live refresh reads the staged file once.
- Disk pressure handling and purging write in batches, and the disk state is recorded only on change.
- Shared code for name patterns, error classification, backoff, spool writes, the SOAP request builder and state queries. The retry delay of a node grows from 30 s to 10 min.
- The stall watchdog of the CUCM client uses the context cause.
- The service sets the umask `0o007`. The capture lock and the umask exist only on Linux; other systems refuse before touching the file system.
- Dependencies: `modernc.org/sqlite` v1.62.0, updated builder image, `govulncheck` v1.10.0 in CI.

## [0.6.0] - 2026-11-20

Buffer contract 4. Image label `buffer-contract="4"`.

### Added

- Live mode for growing files: active call logs and Tomcat `catalina.out` are mirrored as append-only files below `live/<cluster>/<node>/<service>/[<dir>/]<name>~g<UTC>`. Each changed listing fetches the whole file, checks that the stored copy is a byte prefix and appends only complete lines. A rewrite starts a new generation; nothing is truncated or renamed.
- Per-service key `live_include` selects the files. The Downloader removes live generations `live_max_age` (default 24 h) after their last change, and orphans.
- A closed call log that continues its live copy is absorbed and not stored in `logs/` again. One that does not is stored in `logs/` with a WARN.

## [0.5.0] - 2026-11-20

No change to the buffer contract (stays 3).

### Added

- Incident capture: the command `capture --cluster --from --to [--node]` copies the SDL and closed call log files of a time window into `archive_dir`, from the buffer or fetched again from CUCM. It is off unless `archive_dir` is set. Captures are written atomically, limited by `capture_max_gb` (10), locked against each other, and deleted by the service after `capture_max_age` (7 days).

### Changed

- Rotated audit and Tomcat files: CUCM renames every `vos-audit.log.N` on each rotation, so each kept file used to be fetched again. A rotated file is now known by its family (path without the trailing number, `modifiedDate`, size) and is not fetched again once its content was obtained.
- The newest file of a numbered or dated sequence is held back while it grows.
- The sample configuration excludes `vos-audit.log`.
- `Spool.Open` reports a symbolic link in the last path segment as `ErrOutsideRoot`.

## [0.4.0] - 2026-11-13

Buffer contract 3. Image label `buffer-contract="3"`.

### Changed

- A closed file whose listed name ends in `.gz` is stored decompressed, under its name without `.gz`. The stamp and the collision suffix go before the new last extension.
- Hash, size, stamp and `max_unpacked_file_mb` refer to the decompressed bytes. Content that is not gzip counts as a failed attempt.
- The file identity is the remote key, so files stored under contract 2 are not fetched again. Contract 2 `.gz` files in the buffer stay untouched.

## [0.3.2] - 2026-11-13

### Changed

- The error for a rejected access names the missing role. HTTP 401 says that the user name or password was rejected. HTTP 403 from AST names `Standard CCM Admin Users`. A 403 from the log collection API names both roles. The `logcollectionservice2` fault names `Standard SERVICEABILITY`. Other services keep the hint to check the roles.

### Fixed

- A service word that is only punctuation no longer leaves a stray space in that error.

## [0.3.1] - 2026-11-12

### Changed

- `listNodeServiceLogs` is asked of the Publisher, which answers for all nodes.
- Service rows of nodes that left the cluster are dropped.

## [0.3.0] - 2026-11-12

### Changed

- The topology (nodes and services) comes from the RTMT AST interface instead of AXL. The Downloader no longer calls AXL.
- A service that AST reports as not activated is skipped on that node.

## [0.2.0] - 2026-11-12

Buffer contract 2. Image label `buffer-contract="2"`.

### Changed

- The folder of a file below the log root of its service is kept in the stored path.

## [0.1.1] - 2026-11-11

### Security

- Go 1.26.11, which fixes GO-2026-6859 in `net/http`. No other code change.

## [0.1.0] - 2026-11-11

First release after the split from the earlier repository. Buffer contract 1.
