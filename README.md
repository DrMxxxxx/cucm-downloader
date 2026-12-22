# CUCM Downloader

The CUCM Downloader is a container service that copies log files from Cisco Unified Communications Manager (CUCM) clusters to a local buffer, verifies them and leaves them for an Elastic Agent to read. It finds the nodes through the RTMT AST interface (the service-information API of the Real-Time Monitoring Tool, RTMT), lists and downloads the files through the SOAP log collection API (an XML web service), and never parses log content. The service runs offline against a fake CUCM in its tests and passed `probe` against a CUCM 15.0.1 test system.

This is an independent project. It is not affiliated with or endorsed by Cisco. Cisco, Cisco Unified Communications Manager and related names are trademarks of Cisco Systems, Inc.

## Status and tested versions

Release 0.9.0 (2026-12-22) is the first public release. Earlier versions were internal. It writes buffer contract 6, the agreed layout of the files in the buffer that the service and the reader share. This guide describes release 0.9.0. It runs on a CUCM 15.0.1 test system, which is the only version tested.

Release candidate 0.9.0-rc.2 ran for about 67 hours on the CUCM 15.0.1 test system with two nodes, together with the Elastic integration that reads buffer contract 6. No download failed or was lost. The code of 0.9.0 is the same as rc.2.

Verified on that system with release 0.8.0 (the code paths are unchanged in 0.9.0):

- the `~h` stamp of SDL files, which carries the time from the head line of an SDL file (SDL, the Signal Distribution Layer, produces the trace files that hold call data);
- the `~a` stamp of audit files, which carries the time from the header line of an audit file;
- the download of a closed `.gz` file;
- the AST topology with two nodes;
- a closed call log, including its name, its file head and its final line feed;
- live mode for `Cisco CallManager`.

Items that are not yet verified on a real system are listed under [Known limits](#known-limits). The Elastic integration is not yet published (see [Elastic integration](#elastic-integration)). The source is at https://github.com/DrMxxxxx/cucm-downloader. The changes per version are in [`CHANGELOG.md`](CHANGELOG.md).

## What you need

- A Linux host with Docker Engine and the Docker Compose v2 plugin (`docker compose`). The release image is built for `linux/amd64` only, and `linux/amd64` is the only platform tested. Build from source for other platforms. The Dockerfile sets no platform, so a source build takes the architecture of the machine that builds it.
- Docker Desktop is not tested.
- Outbound HTTPS from the host to the Publisher (the node that holds the cluster configuration) and to each node, on `soap_port` (default 8443). The service publishes no port, so nothing has to reach the container.
- A CUCM cluster (tested: 15.0.1) and a CUCM application user with the roles in [The CUCM account](#the-cucm-account). The sample configuration contacts no CUCM and needs no credentials.
- Free disk space for the buffer. By default, downloads pause when free space falls below 20 GB and warn below 50 GB.
- A reader for the buffer, such as the Elastic Agent with the `cucm` integration (see [The buffer and its reader](#the-buffer-and-its-reader)).
- Docker, to build from source. No Go installation is needed.

## Quick start with the published image

> **Not yet possible:** the release image is not yet on Docker Hub, so this path does not work until it is published. Use [Build from source](#build-from-source) until then.

This starts the service with the sample configuration. The cluster in the sample is disabled, so no credentials are needed and no CUCM is contacted.

```sh
git clone https://github.com/DrMxxxxx/cucm-downloader
cd cucm-downloader/deploy
docker compose up -d --no-build
```

`--no-build` makes Compose use the image `docker.io/drmxxxxx/cucm-downloader` with the tag in `deploy/compose.yaml`, and not build it. The image has no shell. By default it starts `run --config /etc/cucm-downloader/config.yaml`.

Check that the service is running:

```sh
docker compose ps
docker compose logs downloader
```

Wait until `docker compose ps` shows `healthy`. The health check has a start period of 60 seconds and runs every 30 seconds. The log contains a JSON line with `"msg":"service starting"` and `"clusters":1`.

Run `probe`, the first check against a real cluster (see [The probe command](download/README.md#the-probe-command)):

```sh
docker compose exec downloader /usr/local/bin/cucm-downloader probe --config /etc/cucm-downloader/config.yaml
```

The sample cluster is disabled, so `probe` prints `probe: no cluster is enabled` and exits with code 1. This is expected. [Connect a cluster](#connect-a-cluster) enables one.

Stop the service with `docker compose down`. It keeps the volumes. `docker compose down -v` also deletes the buffer and the state.

The Compose file runs the container as UID 65532 with a read-only root file system, `cap_drop: [ALL]`, `no-new-privileges:true`, `restart: unless-stopped` and a stop grace period of 90 seconds. No port is published.

The Compose file reads these variables from the shell, or from a `.env` file in `deploy/`:

| Variable | Default | Meaning |
|---|---|---|
| `CUCM_CONFIG` | `./config.example.yaml` | The configuration file. It is mounted read-only at `/etc/cucm-downloader/config.yaml`. A relative path starts at `deploy/`. |
| `CUCM_DATA` | `data` | The volume for `/data`, which holds the buffer. |
| `CUCM_STATE` | `state` | The volume for `/state`, which holds the state database. |
| `CUCM_ARCHIVE` | `archive` | The volume for `/archive`, which holds incident captures. |

The volumes must be declared in `deploy/compose.yaml`. That file declares only `data`, `state` and `archive`. Setting `CUCM_DATA=test-data` alone fails with "undefined volume". Declare the new volume name in the compose file first.

The commands of the binary are below. The container runs `run`. Run the others with `docker compose exec downloader /usr/local/bin/cucm-downloader`.

| Command | Use |
|---|---|
| `run --config <path>` | Runs the service. |
| `status --config <path> [--json]` | Prints the state of the service. See [Read status](download/README.md#read-status). |
| `health --config <path>` | Exits with 0 while the heartbeat is recent. The container health check uses it. It takes no `--json`. |
| `probe --config <path> [--cluster <name>]` | Calls each API once, read-only. See [The probe command](download/README.md#the-probe-command). |
| `capture --config <path> --from <time> --to <time> [--cluster <name>] [--node <name>]` | Copies the files of one time window (experimental). See [The incident capture](download/README.md#the-incident-capture). |

## Build from source

Build the image from the clone. You need Docker only. The Dockerfile compiles the binary in a Go image pinned by digest, with `CGO_ENABLED=0`, and copies it into a distroless image that is also pinned by digest. The build downloads the Go modules, so it needs network access.

```sh
git clone https://github.com/DrMxxxxx/cucm-downloader
cd cucm-downloader/deploy
docker compose up -d --build
```

The source build gets the same image name, `docker.io/drmxxxxx/cucm-downloader`. It has no `version`, `revision` or `created` label. The labels are described in [Image labels](download/README.md#image-labels-notices-and-vulnerability-scan). The tests run in Docker too, see [Build and test](download/README.md#build-and-test).

## Connect a cluster

Do this only when you have an account on the cluster and want the service to contact it.

1. From the repository root (`cd ..` if you are still in `deploy/`), copy the sample configuration and edit it:

   ```sh
   cp deploy/config.example.yaml deploy/config.yaml
   ```

   In the cluster `test`, set `enabled: true` and `publisher` to the Publisher host name, for example `cucm1.example.test`. Set `dns_suffix` if the node names need one, for example `example.test`.

   The service refuses to start with an invalid value, and the error names the field. Each key, its default and its rule are in [Configuration keys](download/README.md#configuration-keys). With `enabled: true`, `username_file` and `password_file` are required. `ca_file` is also required, unless `insecure_skip_verify: true`. Remove or comment out `ca_file` when you use `insecure_skip_verify`, because a `ca_file` line that is still present must hold a valid PEM bundle. See [TLS verification](download/README.md#tls-verification).

2. Create the secret files. `deploy/secrets/` is gitignored and does not exist in a clone, so create it first. Prepare the three files outside the clone, then install each one with the owner the container needs. The owner must be UID 65532, not only the mode:

   ```sh
   install -d -m 0755 deploy/secrets
   sudo install -o 65532 -g 65532 -m 0400 <source> deploy/secrets/cucm_test_ca
   sudo install -o 65532 -g 65532 -m 0400 <source> deploy/secrets/cucm_test_user
   sudo install -o 65532 -g 65532 -m 0400 <source> deploy/secrets/cucm_test_password
   ```

   Replace `<source>` with the path of the file you prepared. The directory must be readable and traversable by UID 65532, which mode `0755` gives. `sudo` is needed because only root can set the owner.

   | File | Content |
   |---|---|
   | `cucm_test_ca` | A PEM bundle with the CA certificate, or with the self-signed certificate of every node. PEM is the text format of certificates. Its content starts with `-----BEGIN CERTIFICATE-----`. |
   | `cucm_test_user` | The user name. |
   | `cucm_test_password` | The password. |

   The certificate needs a subjectAltName (SAN), the list of host names that a certificate is valid for. See [TLS verification](download/README.md#tls-verification). Never commit these files. A password cannot go into the configuration file. A `password` key is rejected as an unknown key.

3. Start with the real configuration and the secrets override:

   ```sh
   cd deploy
   CUCM_CONFIG=./config.yaml docker compose -f compose.yaml -f compose.secrets.example.yaml up -d --no-build
   ```

   For a source build, use `--build` instead of `--no-build`. The override file mounts `./secrets/cucm_test_ca`, `./secrets/cucm_test_user` and `./secrets/cucm_test_password` as secrets. The paths in the configuration, `/run/secrets/<name>`, must match these names.

4. Run `probe` before you rely on the service, then check `status`:

   ```sh
   docker compose exec downloader /usr/local/bin/cucm-downloader probe --config /etc/cucm-downloader/config.yaml
   docker compose exec downloader /usr/local/bin/cucm-downloader status --config /etc/cucm-downloader/config.yaml
   ```

   The `GetClusterInfoList` line of `probe` shows whether the login and the node list work. If a call fails, see [When the service does not start](#when-the-service-does-not-start).

## The CUCM account

The Downloader only reads, but CUCM has no read-only role for the log collection API. The service calls these APIs. It does not call AXL, PerfMon or CDR. With the group below, AXL answers HTTP 403.

| API | Endpoint (HTTPS, `soap_port`) | Calls | Role | Status |
|---|---|---|---|---|
| RTMT AST | `/ast/ASTIsapi.dll` | `GetClusterInfoList`, `GetPreCannedInfo&Items=getServiceInfoRequest` (sent to the Publisher, and to a stored Subscriber, another node of the cluster, as fallback) | Standard CCM Admin Users | verified on CUCM 15.0.1, 2026-11-13 |
| Log collection (SOAP) | `/logcollectionservice2/services/LogCollectionPortTypeService` | `listNodeServiceLogs`, `selectLogFiles` | Standard SERVICEABILITY | verified, same date |
| File download (DIME) | `/logcollectionservice/services/DimeGetFileService` | `GetOneFile` | same group as the log collection API | verified (the `GetOneFile` line of `probe`, with a running service) |

To set up the account:

1. Create an access control group, for example `cucm-downloader`, with exactly two roles: **Standard CCM Admin Users** and **Standard SERVICEABILITY**.
2. Create an application user and put it only in that group.

The roles decide which calls succeed:

| Roles of the group | AST (`GetClusterInfoList`, `getServiceInfoRequest`) | Log collection (`listNodeServiceLogs`, `selectLogFiles`) |
|---|---|---|
| Standard CCM Admin Users | ok | fault `... is not authorized to access logcollectionservice2` |
| Standard SERVICEABILITY | HTTP 403 | not reached |
| both | ok | ok |

`Standard SERVICEABILITY Read Only` and `Standard RealtimeAndTraceCollection` do not open the log collection API. With this group the user cannot use AXL (HTTP 403).

The log collection API caches the rights of a user for a while. After you change the roles, a call can still succeed with the old rights. Check a role change again after some time, or with a fresh user.

If `Standard SERVICEABILITY` is missing, the service pauses the cluster for 15 minutes. See [Access rejected](download/README.md#access-rejected).

**Verified:** the two roles above, on CUCM 15.0.1, checked on 2026-11-13 with `probe` and a running service.

**Not verified:** the Downloader only reads, but Standard SERVICEABILITY can also change serviceability settings. A custom role with only the log collection resource has not been tried. Until it has, the two roles are the tested minimum, not a proven least privilege. Roles on other CUCM versions are not verified.

## The buffer and its reader

The buffer is the directory `/data`, where downloaded files wait until a reader takes them. It has two areas: `logs/` for closed files and `live/` for growing files, which exist only when live mode is on. The paths, the file modes, the rights of a reader and the rules for deleting files are described in [How files are stored](download/README.md#how-files-are-stored).

Only the Downloader deletes files in `live/`. A reader must never delete, rename or truncate them.

The image creates `/data` (`0770`), `/state` (`0750`) and `/archive` (`0750`), owned by UID 65532, so new named volumes inherit that owner. A bind mount keeps the owner of the host directory, so create the directories first:

```sh
install -d -o 65532 -g 65532 -m 0770 <data path>
install -d -o 65532 -g 65532 -m 0750 <state path>
install -d -o 65532 -g 65532 -m 0750 <archive path>
```

On SELinux hosts, a bind mount also needs the `:Z` option.

For production, use bind mounts on a dedicated local file system. Set them with `CUCM_DATA` and `CUCM_STATE` as absolute paths. Put the state on a different file system than the data.

With live mode, some growing files are also copied to `live/`. A closed call log can then appear in both areas, and a reader removes the repeated lines. See [Live mode](download/README.md#live-mode). Audit files get the stamp `~a` in their names. See [Audit stamp](download/README.md#audit-stamp). The file layout and the reader rules are in [`docs/design/buffer-contract.md`](docs/design/buffer-contract.md).

## Elastic integration

The Elastic integration `cucm` (data streams, ingest pipelines that parse each record, metrics and dashboards for the Elastic Agent) reads the buffer. It is proposed for the Elastic integrations catalogue and is not published yet. The Downloader and the integration share only the buffer contract, specified in [`docs/design/buffer-contract.md`](docs/design/buffer-contract.md).

## Compatibility

| Downloader version | Buffer contract | Integration `cucm` version |
|---|---|---|
| 0.9.0 | 6 | not yet published |
| 0.8.0 | 5 | - |
| 0.6.0, 0.7.0 | 4 | - |
| 0.4.0, 0.5.0 | 3 | - |
| 0.2.0 to 0.3.2 | 2 | - |
| 0.1.0, 0.1.1 | 1 | - |

A dash means that no integration version is recorded for that row.

Buffer contract 6 is specified in [`docs/design/buffer-contract.md`](docs/design/buffer-contract.md). The rules that matter most for a reader:

- Read `logs/` for closed files. Read `live/` for growing files. `live/` exists only when live mode is on.
- Never delete, rename or truncate a file in `live/`. Only the Downloader removes them.
- When a closed call log is in both `logs/` and `live/`, remove the repeated lines.
- A stored path is never reused for other content, and `logs/` holds no empty files (contract section 4, rule 3, and section 3).
- Closed `.gz` files are stored unpacked, under their name without `.gz`. Gzip files that buffer contract 2 left (versions 0.2.0 to 0.3.2) stay in the buffer for up to `buffer_max_age` after an upgrade, so a reader must still accept them.

## Known limits

These items are limits of the design, or are not verified on a real system. The verified items are under [Status and tested versions](#status-and-tested-versions).

- **Throttling:** CUCM may throttle requests. An HTTP 503 answer, or a SOAP fault whose text the service reads as throttling, makes it back off, with the timing in [Read status](download/README.md#read-status). The fault texts that CUCM uses for throttling are not verified, so a throttling fault may be handled as an ordinary error.
- **File download content type:** The content type of `GetOneFile` for files that are not `.txt` is not verified.
- **Non-ASCII call logs:** Call logs with non-ASCII characters are not verified.
- **Rotation of `catalina.out` in live mode:** Live mode for `catalina.out` is not verified on a real system, and neither is its rotation. If the remote file is rewritten, the live mode starts a new generation file (see [Live mode](download/README.md#live-mode)).
- **Incident capture (experimental):** The incident capture is built and tested offline. It is not verified on a real system. See [The incident capture](download/README.md#the-incident-capture).
- **Node restart:** It is not yet observed on a real system what the Downloader does while a CUCM node stops and starts. No pause is expected. An `access rejected` pause during node start-up would be a fault. The gaps and the `lost` counters after such a restart are not yet checked.
- **Least-privilege role:** The two roles of [The CUCM account](#the-cucm-account) are the tested minimum, not a proven least privilege. A custom role with only the log collection resource has not been tried.
- **Node that leaves the cluster:** The service stops listing the node at the next node-list refresh (every 15 minutes) and drops its service states then. Its pending and failed rows are never purged, so `status` keeps counting them as open and the age of the oldest open file keeps growing. Unread files in the buffer leave by `buffer_max_age`, and its live files leave by `live_max_age`.
- **One service per state directory:** A second `run` with the same `state_dir` exits with code 78, because the first one holds `service.lock`. See [One service per state directory](download/README.md#one-service-per-state-directory).

## When the service does not start

This section lists the errors that a user can trigger, with the cause and the fix. Errors go to standard error. Invalid configuration and unwritable storage stop the service with exit code 78.

| Exit code | Meaning |
|---|---|
| 0 | OK. |
| 1 | Runtime failure, for example a failed `probe` call or a failed `health` check. |
| 2 | Usage error, for example an unknown option or an extra argument. |
| 78 | Invalid configuration, or a storage area is not writable. |

| Message | Cause | Fix |
|---|---|---|
| `invalid configuration: <field>: <message>` (several errors are joined by `; `) | A value is missing or wrong. The message names the field, for example `clusters[0].publisher: must be a bare host name, without scheme, port or path`. The values are never shown. | Correct the named field in the configuration file. |
| `<field>: unknown key` | A key that the service does not know. A `password` key is rejected. An older file may still contain `clusters[N].axl_version`, which gives `clusters[N].axl_version: unknown key`, because the service no longer calls AXL. | Delete the key. Put the password in `cucm_test_password`, not in the configuration. |
| `<field>: cannot be read: <os error>` | A secret file (`username_file`, `password_file` or `ca_file`) is missing or cannot be read by UID 65532. The example field names are `clusters[0].username_file` and `clusters[0].ca_file`. | Install the file with the owner UID 65532 and mode `0400`, as in [Connect a cluster](#connect-a-cluster), step 2. Check that the secret names in `compose.secrets.example.yaml` match the file paths. |
| `<field>: must not be empty` | A secret file exists but is empty. | Write the value into the file. |
| `clusters[N].ca_file: must hold at least one certificate` | The CA file is empty. | Put the PEM bundle into the file. |
| `clusters[N].ca_file: holds text that is not PEM before block N` | The CA file has text before a PEM block. | Remove the text, so that the file holds only PEM blocks. |
| `clusters[N].ca_file: block N is not valid PEM` | A PEM block is malformed. | Replace the bundle with a valid PEM file. |
| `clusters[N].ca_file: block N is not a certificate` | A PEM block is not of type `CERTIFICATE`. | Keep only certificate blocks in the file. |
| `clusters[N].ca_file: block N cannot be parsed as a certificate` | A certificate block does not parse. | Replace the bundle with valid certificates. |
| `clusters[N].ca_file: holds a block that is not valid PEM` | The number of blocks that start does not match the number of blocks read. | Remove the malformed block. |
| `storage not writable: <path> (uid <n>): <cause>` | The data volume or bind mount is not writable by UID 65532. | Set the owner with the `install -d` commands in [The buffer and its reader](#the-buffer-and-its-reader). |
| `state database not writable: <path> (uid <n>): <cause>` | The same, for the state directory. | The same fix, for `/state`. |
| `archive_dir` errors (exit 78) | `archive_dir` is not an absolute path, or it is, contains or lies inside `data_dir` or `state_dir`. | Set `archive_dir` to an absolute path outside the data and state directories. |
| `another service holds the lock: <path>; only one service may use a state_dir` (exit 78) | A second `run` uses the same state directory while the first one runs. | Stop the other service. Only one service may run per state directory. |
| `state directory not writable: <path> (uid <n>): <cause>` (exit 78) | The service cannot open `service.lock` in the state directory. | The same fix as for `state database not writable`, for `/state`. |
| `state_dir: must not be, contain or lie inside data_dir` (exit 78) | `data_dir` and `state_dir` are equal, or one lies inside the other. | Use two separate directories, for example `/data` and `/state`. |
| `clusters[N].services[M].list_interval: must be at least 10s` or `clusters[N].reconcile_interval: must be at least 60s` (exit 78) | An interval is below its minimum, zero or negative. | Raise the value. See [Limits of the configuration](download/README.md#limits-of-the-configuration). |
| `clusters[N].live_reader_confirmed: unknown key` (exit 78) | The key was removed. | Delete the key. |
| `probe: no cluster is enabled` (exit 1) | No cluster has `enabled: true`. | Enable a cluster, see [Connect a cluster](#connect-a-cluster). |
| `probe: several clusters are enabled, name one with --cluster` (exit 1) | More than one cluster is enabled. | Add `--cluster <name>`. |
| `probe: no enabled cluster named "<name>"` (exit 1) | The name given with `--cluster` is not an enabled cluster. | Use the name of an enabled cluster. |
| `warning: TLS verification is OFF for this cluster` | The first line of `probe`. `insecure_skip_verify: true` is set. | Use it on test systems only. Fix the certificate instead, see [TLS verification](download/README.md#tls-verification). |
| `FAILED after <time>: <error>` in `probe` | A call failed. Calls that do not depend on it still run. | Read the error. A node name outside the domain needs an entry in `node_overrides`, see [How node names are resolved](download/README.md#how-node-names-are-resolved). |
| `probe: at least one call failed` (exit 1) | At least one call of `probe` failed. It is printed after the call lines. | Read the `FAILED` lines above it. |
| `access rejected, cluster paused` (ERROR in the log) | CUCM rejected the login, or the user lacks a role. The cluster pauses for 15 minutes. | See [Access rejected](download/README.md#access-rejected). |
| `health` fails with `no heartbeat recorded yet`, or `last heartbeat is <age> old, the limit is 2m0s` | The service is not running, or it has stopped writing its heartbeat, which it writes every 30 seconds. | Check `docker compose logs downloader`. |
| `disk` line with level `pause` in `status` | Free space is below the pause threshold (default 20 GB). Downloads pause. | Free space on the data volume. The service resumes by itself. |

## More documentation

- [`download/README.md`](download/README.md): the reference for the Downloader. It covers how files are stored, the cluster connection details, `probe`, `status`, access rejection, the incident capture, the metrics, and how to build and test.
- [`docs/design/buffer-contract.md`](docs/design/buffer-contract.md): the contract for the buffer, which the reader and the Downloader share.
- [`deploy/config.example.yaml`](deploy/config.example.yaml): the sample configuration, with comments.
- [`CHANGELOG.md`](CHANGELOG.md): the changes per version.
- [`SECURITY.md`](SECURITY.md): how to report a vulnerability privately, and how to run the Downloader safely.
- [`CONTRIBUTING.md`](CONTRIBUTING.md): how to contribute, with the sign-off rule, the build and test steps, the style and the changelog rules.

## Licence

The CUCM Downloader is licensed under the Apache License, Version 2.0. The full licence text is in the file [`LICENSE`](LICENSE).

The Downloader includes third-party Go modules and the Go standard library. Their licence texts and notices are in [`download/THIRD_PARTY_NOTICES.txt`](download/THIRD_PARTY_NOTICES.txt). The container image carries the same file at `/usr/share/doc/cucm-downloader/THIRD_PARTY_NOTICES.txt`. The file covers the modules that the release binary links, not the test-only modules.

The runtime image is based on the distroless image `gcr.io/distroless/static-debian13`, pinned by digest in `download/Dockerfile`. It contains a few Debian packages, such as the time zone data and the CA certificates. Their copyright files are kept unchanged in the image under `/usr/share/doc/<package>/copyright`. The distroless project is at https://github.com/GoogleContainerTools/distroless, and the sources of the Debian packages are available from Debian.
