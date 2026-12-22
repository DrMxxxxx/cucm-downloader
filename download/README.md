# CUCM downloader

This is the reference for the downloader: how files are stored in the buffer, how the service connects to a cluster, what the commands print, the incident capture, the metrics, and how to build and test. The buffer is the directory where downloaded files wait for the reader. The buffer contract is the agreed file layout that the service and the reader share, specified in [`buffer-contract.md`](../docs/design/buffer-contract.md). For install and first start, see [README](../README.md). Items that are not verified on a real system are listed under [Known limits](../README.md#known-limits).

## Configuration keys

The configuration is a YAML file. The service reads it once at start. It refuses every key that is not in the tables below with `unknown key`, so a removed key stops the start. This applies to `axl_version` and `live_reader_confirmed`, which were removed, and to `password`, which is never a key: the password goes in the file named by `password_file`. The sample file is [`deploy/config.example.yaml`](../deploy/config.example.yaml).

- A key with a default may be left out. A value you set, even `0`, replaces the default and is checked.
- Durations use Go syntax, for example `10s`, `30m` or `168h`.
- Sizes in GB and MB are decimal: 1 GB is 1,000,000,000 bytes and 1 MB is 1,000,000 bytes.

### Top level

| Key | Type | Default | Meaning |
|---|---|---|---|
| `data_dir` | absolute path | required | The buffer. In the container it is `/data`. Must not be equal to, contain or lie inside `state_dir`. |
| `state_dir` | absolute path | required | The state database and `service.lock`. In the container it is `/state`. |
| `log_level` | `debug`, `info`, `warn` or `error` | `info` | Lowest level of the JSON log. See [Log level](#log-level). |
| `limits` | object | | Limits shared by all clusters. See the next table. |
| `disk` | object | | Free-space thresholds. See the next table. |
| `clusters` | list | required, at least one | One entry per cluster. See the cluster table. |
| `archive_dir` | absolute path | empty, capture off | Folder of incident captures (experimental). Must not be equal to, contain or lie inside `data_dir` or `state_dir`. See [The incident capture](#the-incident-capture). |
| `capture_max_age` | duration | `168h` | Age at which `run` deletes a capture. Must be positive. |
| `capture_max_gb` | whole number, 1 or more | `10` | Size limit of one capture, in GB. |

### Limits and disk

| Key | Type | Default | Meaning |
|---|---|---|---|
| `limits.max_bulk_total` | whole number, 1 or more | `32` | Bulk downloads that run at once, over all clusters. |
| `limits.max_unpacked_file_mb` | whole number, 1 or more | `1024` | Largest size of a gzip file once unpacked, in MB. A bigger file fails the check (see [How files are stored](#how-files-are-stored)). |
| `disk.warn_below_free_gb` | whole number | `50` | Free space below which the disk level is `warn`. Must be higher than `pause_below_free_gb`. |
| `disk.pause_below_free_gb` | whole number, 1 or more | `20` | Free space below which downloads pause. Must be lower than `warn_below_free_gb`. |
| `disk.emergency_evict` | `true` or `false` | `false` | `true` deletes the oldest unread files when the pause threshold is reached. |

### Per cluster (each item of `clusters`)

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | text | required | Unique cluster name. It starts with a letter or digit and holds only letters, digits, `.`, `_` and `-`. |
| `enabled` | `true` or `false` | `false` | `true` makes the service contact the cluster. Then `username_file`, `password_file` and, unless `insecure_skip_verify` is `true`, `ca_file` are required. |
| `publisher` | host name | required | The Publisher, a bare host name without scheme, port or path. |
| `soap_port` | 1 to 65535 | `8443` | Port of the AST and SOAP calls. |
| `ca_file` | path | none | PEM bundle for the TLS check of an enabled cluster. It is read when it is set, even with `insecure_skip_verify: true`. Not read for a disabled cluster. |
| `insecure_skip_verify` | `true` or `false` | `false` | `true` turns TLS verification off. Test systems only. |
| `username_file` | path | required when enabled | File with the CUCM user name. Read only when the cluster is enabled. |
| `password_file` | path | required when enabled | File with the password. Read only when the cluster is enabled. |
| `dns_suffix` | DNS name | empty | Domain of the node names. Set it when the Publisher is an IP address. |
| `node_overrides` | map of node name to host name or IP address | empty | Address to use for one node. Node names are compared without case, so two keys that differ only in case are refused. |
| `buffer_max_age` | duration | `30m` | Age at which an unread file in `logs/` is deleted. Must be positive. |
| `live_max_age` | duration | `24h` | A live file is removed after this time without change. Must be positive. |
| `max_lookback` | duration | `168h` | How far back a listing reaches. Must be positive. |
| `reconcile_interval` | duration | `15m` | Time after which the next listing is a full one. At least `60s`. |
| `sdl_deadline` | duration | `10m` | Time CUCM needs to overwrite an SDL file. Used until the service has a measurement. Must be positive. |
| `limits` | object | | Download limits of the cluster. See the two rows below. |
| `limits.max_bulk_per_node` | whole number, 1 or more | `4` | Bulk downloads at once for one node. Must not exceed `limits.max_bulk_per_cluster`. |
| `limits.max_bulk_per_cluster` | whole number, 1 or more | `20` | Bulk downloads at once for one cluster. Must not exceed `limits.max_bulk_total`. |
| `services` | list | required, at least one | The CUCM services to fetch. See the next table. |

### Per service (each item of `services`)

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | text | required | CUCM service name, for example `Cisco CallManager`. Unique within the cluster. With the spaces removed, it must match the cluster name pattern: it starts with a letter or digit and holds only letters, digits, `.`, `_` and `-`. |
| `list_interval` | duration | required | Time between two listings of the service. At least `10s`. |
| `priority` | whole number, 1 or more | required | Queue order. A lower number is downloaded first, and files of equal priority go oldest first. |
| `exclude` | list of patterns | empty | Files that are not fetched. Patterns use the `path.Match` syntax of Go. A pattern must not exclude SDL files, except the active `.gzo` file. |
| `live_include` | list of patterns | empty | Files mirrored into `live/` (see [Live mode](#live-mode)). A pattern must not select SDL files. |

## How files are stored

- A closed file (name ends in lower-case `.gz`) is stored decompressed, under its name without `.gz` (buffer contract 3). The Elastic Agent reads gzip only as a beta feature, so it reads the plain file. The service verifies the file while it unpacks it: the transferred size must equal the listed size, the gzip checksum and length must be correct, and the decompressed size must not exceed `max_unpacked_file_mb`. All gzip members are decoded and the bytes are copied unchanged, without charset conversion. A file that fails a check is retried, and after 10 failed attempts it is marked `lost`. Every other file is stored byte for byte as CUCM delivers it.
- A file of 0 bytes is not stored, and neither is a valid gzip of empty content. The service records it as handled: its status is `ingested` and the node counter `empty` goes up by one. The service logs INFO `empty file not stored`. The Agent never sees such a file. The incident capture is the exception: it keeps empty files.
- A stored path is not used for other content while the service still records it. A later version with other content gets the suffix `~<sha8>` before the last extension, for example `catalina~<sha8>.out`. The service keeps the record of a stored file for at least 14 days after it was deleted, and for as long as CUCM still lists that version. The same bytes may use the path again.
- The Elastic Agent reads the stored files and deletes each file after reading it. Files that contract 2 stored gzipped stay in the buffer unchanged until the Agent deletes them or `buffer_max_age` removes them, and they are not downloaded again.
- The buffer is short. `buffer_max_age` (per cluster, default `30m`) is the maximum age of a file the Agent has not read. After that time the service deletes the file. Long-term retention is not done here. It is done with ILM (index lifecycle management) in Elasticsearch.
- Files appear under `/data/logs/<cluster>/<node>/<service>/<YYYY-MM-DD>/[<dir>/]<name>` and are complete once visible. The date is the UTC storage date. `<dir>` is optional: it is the folder of the file on the CUCM node below the fixed log root of its service. For example, the four Tomcat instances of a node store their `catalina.out` as `.../CiscoTomcat/2026-11-11/catalina.out`, `.../2026-11-11/axl-tomcat/catalina.out`, `.../2026-11-11/ssosp-tomcat/catalina.out` and `.../2026-11-11/uds-tomcat/catalina.out`, so the files of one instance stay apart from the others. A file directly in the log root, or in a service without a fixed log root, has no `<dir>`. If a folder name breaks the rules of the contract, the file is stored without `<dir>` and the service logs the warning `folder of the file breaks the buffer contract, stored without it`. Empty `<dir>` folders are removed together with their day folder once it is older than yesterday.
- Folders are created with mode `0770`, files with `0640`, and the group is 65532. A reader needs read access to files and write access to folders, because it deletes them. It mounts the buffer read-write and gets a stop grace period of 1 minute. Only the Downloader deletes files in `live/`. A reader must never delete, rename or truncate them (contract 6, section 7.4).
- The stored name of a file with a valid head line (the first line of an SDL file, with date, time and UTC offset) carries a stamp before the last extension. The Ingest pipeline needs it to build the timestamp of each record, because a record line holds only the time of day. The stamp changes only the name, not the bytes or the folders. The format, a name collision and examples are in [`buffer-contract.md`](../docs/design/buffer-contract.md).
- A file without a valid head, or with a name too long for the stamp, is stored under the plain name. This is no error. For an SDL file the service logs the warning `sdl file stored without head stamp, timestamps are estimated`.
- Audit files get a stamp of their own, `~a` (see [Audit stamp](#audit-stamp), and section 2.3 of the contract). This Downloader writes buffer contract 6. Every closed call log is stored here in full, whether or not it was mirrored in `live/` (see [Live mode](#live-mode)).

### Rotated and growing files

CUCM rotates some logs by renaming them: `vos-audit.log.1` becomes `vos-audit.log.2`, and so on, with the same content, date and size. The service does not fetch such a file again. If a file of the same family (same path up to the number) with the same `modifiedDate` and size was already stored, the new number is only counted as renamed. A file whose content was not obtained yet is fetched under its new number. The stored name stays the one the file had when it was fetched, so the buffer contract does not change.

A growing file is not fetched while it grows:

- The newest file of a numbered sequence (such as `Audit00000027.log`) is held until a newer number exists.
- The newest file of a dated sequence (such as `manager.2026-11-18.log`) is held until a newer date exists, or until its date is two UTC days back.
- Fixed names of active files cannot be recognised by position. Exclude them in the service configuration, as the sample `deploy/config.example.yaml` does:

```yaml
services:
  - name: Cisco Audit Logs
    exclude: ["vos-audit.log"]
```

The sample excludes `vos-audit.log`. `catalina.out` holds most of the Tomcat content, and the dated `catalina.YYYY-MM-DD.log` files are much smaller. Copying `catalina.out` as a full file per version does not work, because the Elastic Agent identifies a file by its first 1024 bytes and every version starts the same. The sample therefore selects `catalina.out` for the live mode (see [Live mode](#live-mode)) instead of excluding it. Without the live mode, exclude `catalina.out`. The closed dated Tomcat files are fetched in any case. The first run after `Cisco Audit Logs` is switched on fetches every kept rotated file once.

At log level `debug` (see [Log level](#log-level)), the record `listing done` shows `renamed` (files not recorded again) and `active` (files held back).

### Live mode

The live mode mirrors growing files (the active call logs `calllogs_*.txt.gzo` of `Cisco CallManager`, and `catalina.out` of `Cisco Tomcat`) as append-only files below `/data/live/`. Each refresh fetches the whole file, checks that the content already taken is still its start, and appends only complete lines. If the remote file was rewritten, a new generation file starts. Set `live_include` on a service to turn the live mode on for that service. Nothing else is needed:

```yaml
clusters:
  - name: test
    live_max_age: 24h             # live files are removed after this time without change
    services:
      - name: Cisco CallManager
        live_include: ["calllogs_*"]
```

| Item | Rule |
|---|---|
| Path | `<data>/live/<cluster>/<node>/<service>/[<dir>/]<stem>~g<YYYYMMDDTHHMMSSZ><ext>`, for example `live/test/cucm1/CiscoTomcat/catalina~g20261120T020512Z.out` |
| `live_include` | Per service: name patterns that are mirrored in `live/`, for example `["calllogs_*"]` or `["catalina.out"]`. SDL files cannot be selected. |
| `live_max_age` | Per cluster, default `24h`, must be positive. The Downloader removes a live file after this time without change. Only the Downloader deletes files in `live/`; a reader must never delete, rename or truncate them (contract 6, section 7.4). |
| `status` | Prints a line `live <cluster>/<node>: files=<n> generations=<n> bytes=<n> appended=<n> fetched=<n> mismatches=<n> vanished=<n>` for each node with live data. `appended` and `fetched` are bytes. |

`live/` is a preview. A closed call log is always stored in full in `logs/`, also when it continued its live copy. Then its remaining lines are also appended to the live file, and the live file is sealed, so a reader that reads both areas sees those lines twice and removes the repeats (contract 6, section 7.6). Without a reader of `live/`, live files are removed unread after `live_max_age`, and no closed call log is lost.

The sample sets `live_include` for `Cisco CallManager` and `Cisco Tomcat`. Remove those lines if you do not want them.

If you remove a `live_include` pattern, nothing more is appended. The existing live files stay until `live_max_age` has passed, and are then removed. Closed call logs are stored in `logs/` as always. Turning the live mode on again starts a new generation with the whole content. Rows of live files that no service selects any more are purged 14 days after their last full listing. The rules for readers are in section 7 of [`buffer-contract.md`](../docs/design/buffer-contract.md).

A closed call log can end without a final line feed. The service stores its bytes as they are. For each such file it logs INFO `closed call log ends without line feed` once, with `cluster`, `node`, `remote_path` (the closed file) and `live_path` (the active file), and counts it in the node counter `live_unterminated`. The `live` object of the `metrics` event has the field `unterminated`. The text of `status` does not show it.

A live file can also end with an incomplete line: an append that failed or was interrupted, for example by a full disk or a crash, leaves bytes after the last line feed. The service never appends to such a file again. The next refresh starts a new generation that holds the line in full, and the reader must not read the incomplete end (contract 6, sections 7.2 and 7.7). When the service removes the file, it logs WARN `live file ended with an incomplete line` and counts it in the node counter `live_incomplete`. The count is the `incomplete` field of the `live` object in the `metrics` event and in `status --json`. The text of `status` does not show it. If the end cannot be checked, the service logs WARN `live file end not checked` and removes the file without counting it.

If the service cannot store a closed call log after it sealed the live file (for example after a crash), the file stays `pending` and is fetched again. If CUCM deleted it meanwhile, it ends `lost`, which `status` shows.

### Audit stamp

An audit file (`Cisco Audit Logs`, for example `AuditApp/Audit00000033.log`) starts with a header line `HH:MM:SS.mmm HDR|MM/DD/YYYY`, and its record lines hold only the time. The service reads the header while it stores the file and adds the stamp `~a<YYYYMMDD>T<HHMMSSmmm>` to the name, followed by `_<offset>-<days>` for each later day change, for example `Audit00000033~a20261120T184727000_1f3a2c-1.log`. A file without a valid header keeps its plain name. The rules, the examples A1 to A7 and the reader rules are in section 2.3, section 5.1 and section 4 of [`buffer-contract.md`](../docs/design/buffer-contract.md).

## Log level

The top-level key `log_level` sets the lowest level that the JSON log of `run` and `capture` writes to standard output:

```yaml
log_level: info   # debug, info, warn or error
```

The four levels are `debug`, `info`, `warn` and `error`, and the default is `info`. Only these lower-case words are accepted. Any other value, such as `DEBUG` or `verbose`, stops the start with exit code 78. The level is read once at start, so a change needs a restart. Lines written before the configuration is read go to standard error and are not filtered.

## Cluster connection details

The Publisher lists the nodes of the cluster, and the service connects to each node itself. This section explains how the service chooses the address of each node and how it checks certificates.

### How node names are resolved

The Publisher lists the nodes of its cluster through the RTMT AST interface (`GetClusterInfoList`). The service sends credentials to the address it picks for each node, so it does not trust the list blindly. The service remembers the fully qualified names (FQDN) of the last successful node list. For each node name, in this order:

1. An entry in `node_overrides` (node name to host name or IP address) wins. The node name is matched without regard to case: `CUCM1` in the config finds the node that CUCM reports as `cucm1`. Two keys of one cluster that differ only in case are a configuration error (`must not repeat the node name <first> in another case`), and the service does not start.
2. A name equal to the `publisher` value is used as it is. This covers a node whose name is an IP address.
3. If the domain is known, an FQDN from the last node list is used when it lies inside the domain. An FQDN outside the domain is not contacted. The error tells you to add the node to `node_overrides`. The domain is `dns_suffix` if set, otherwise the Publisher's domain (everything after the first dot of `publisher`).
4. Without a known FQDN, a short name (no dot) gets the domain added, or stays as it is if the domain is unknown. A dotted name must end in the domain. An IP address that is not the Publisher, or a name outside the domain, is not contacted. The error tells you to add the node to `node_overrides`.

After a restart, no FQDN is known until a node list has succeeded.

The node name is also the node folder in the buffer. If you rename a CUCM server (System > Server, for example from `cucm1` to `cucm1.example.test`), the service treats it as a new node: its first listing is a full one, so it fetches every file the node still lists (not only the last `max_lookback`) again and stores them under the new folder, so the reader ingests that content a second time. The service state of the old name is dropped; the files already in the old folder leave the buffer by being read or by `buffer_max_age`. Rename servers before the first run, or clean up the duplicates on the reader side.

If the Publisher is given as an IP address, there is no domain. Then set `dns_suffix`, or list each node in `node_overrides`.

If the Publisher does not answer the node list, the service asks each stored Subscriber (another node of the cluster) in turn, by name, and takes the first answer. If none answers, it works with the stored list and `status` shows `topology_stale`. The node list is refreshed every 15 minutes, or after 1 minute following a failure.

### TLS verification

The service checks the server certificate against `ca_file`. For a test system without a usable certificate chain you can set, per cluster:

```yaml
insecure_skip_verify: true
```

The default is `false`. **Use this only on test systems.** Without verification, your credentials can reach an impostor. The service logs a warning at every start, and `status` and the metrics event show the setting.

With `insecure_skip_verify: true`, `ca_file` is optional. If the `ca_file` line is still present, the file is still read, and a file that is not a valid PEM bundle stops the service. The sample configuration sets `ca_file`, so remove or comment out that line when you use `insecure_skip_verify`.

**The certificate needs a subjectAltName (SAN).** Go checks the host name against the SAN only and ignores the CN. The default self-signed Tomcat certificate of CUCM 15 has a CN and no SAN, and each node has its own, so the check fails. CUCM 15 can create a self-signed **multi-server (SAN)** Tomcat certificate: one certificate for all nodes, with every node's FQDN as SAN. Checked on a test system on 2026-11-13: with that certificate as `ca_file` and `insecure_skip_verify: false`, `probe` passes and both nodes verify. In production, a CA-signed multi-server certificate with the CA as `ca_file` works the same way.

## The probe command

`probe` is the first check against a real cluster. It calls each API once, read-only, and stores nothing. It runs only when you start it.

```sh
docker compose exec downloader /usr/local/bin/cucm-downloader probe --config /etc/cucm-downloader/config.yaml
```

Add `--cluster <name>` when more than one cluster is enabled. Without it, the only enabled cluster is used. It exits with an error if no cluster, or several clusters, qualify.

It runs these calls in order, on the first node returned and the first configured service, and prints one line for each:

| Line | Call | Checks |
|---|---|---|
| `GetClusterInfoList` | AST, sent to the Publisher | The login works and the node list is readable. The detail is `<n> nodes: <name>(<usage>) ...`. |
| `getServiceInfoRequest` | AST, sent to the Publisher | The service states are readable. The detail is `<n> hosts, <m> unmatched`. |
| `listNodeServiceLogs` | SXML, sent to the Publisher with the node list | The Publisher answers for all nodes. The detail is `<n> nodes, <m> unmatched, configured service "<s>" offered on <node>: <bool>`. |
| `selectLogFiles` | SXML, sent to the node | A listing without date filter works. It picks the smallest `.gz` file. |
| `GetOneFile` | SXML, sent to the node | The file downloads and its size equals the listed size. The content is discarded. |

A line reads `<call>: ok in <time>, <detail>` or `<call>: FAILED after <time>: <error>`. If a call fails, the later calls that do not depend on it still run. The exit code is 1 if any call failed. If a call failed, `probe` prints `probe: at least one call failed` after the call lines. If TLS verification is off, the first line is a warning: `warning: TLS verification is OFF for this cluster`.

## Run the service

`run` starts the service. At start it loads and checks the configuration, takes a lock on the state directory, and then opens the buffer and the state database. An error at any of these steps exits with code 78 and is printed to standard error.

### One service per state directory

`run` takes an exclusive lock on the file `service.lock` in `state_dir`. The lock is taken before the buffer or the state database is touched, and the attempt does not wait. Two services on one buffer and state database would race on the same files, so the second one refuses to start:

```text
another service holds the lock: /state/service.lock; only one service may use a state_dir
```

If the lock file cannot be opened, the service exits with 78. For example, UID 65532 has no write access to the state directory:

```text
state directory not writable: /state/service.lock (uid 65532): open /state/service.lock: permission denied
```

The kernel releases the lock when the process ends, also after a crash. The file is not deleted. The commands `status`, `health`, `probe` and `capture` take no lock, so they work while a service runs.

### Exit codes of run

| Code | Meaning |
|---|---|
| 0 | The service stopped normally, after SIGTERM or SIGINT. |
| 1 | Runtime failure. The reason is printed to standard error. |
| 2 | Usage error, for example an unknown option. |
| 78 | Invalid configuration, another service holds the lock, or a storage area is not writable. |

### Limits of the configuration

The minimums of `list_interval` (`10s`) and `reconcile_interval` (`60s`) are checked at start. A value below its minimum, including zero and a negative value, exits with 78. The reasons:

- A listing every few milliseconds would load the cluster.
- A listing is a full one when `reconcile_interval` has passed since the last full listing. The sample lists every 60 seconds, so a shorter interval would make nearly every listing a full one.

`data_dir` and `state_dir` must not be equal, and neither may lie inside the other. Otherwise the retention of the buffer could reach the state database or the lock file. The check compares the cleaned paths, so `/data` and `/data2` are allowed. The error is `state_dir: must not be, contain or lie inside data_dir`.

## Read status

```sh
docker compose exec downloader /usr/local/bin/cucm-downloader status --config /etc/cucm-downloader/config.yaml
```

Add `--json` for machine-readable output, see [JSON output](#json-output). The text output starts with a `generated:` line, then a `heartbeat:` line. The other lines are:

- `generated`: the time when the report was made.
- `heartbeat`: when the service last wrote its heartbeat. `health` fails if it is older than 2 minutes.
- `disk`: the level (`ok`, `warn` or `pause`), free bytes and the time since the level began. Downloads pause on low disk space, and also when the data volume cannot be verified. The reason appears as `disk error`.
- `sweep`: the last maintenance run, with counts of files marked `ingested` or `evicted`, failures, purged rows and pruned folders. A `sweep error` line gives the cause of a failed sweep.
- `cluster <name>`: file counts per status (`pending`, `failed`, `stored`, `lost`, `ingested`, `evicting`, `evicted`), stored bytes, and the age of the oldest open and oldest stored file. Extra lines appear only when needed:
  - `TLS verification is OFF` if `insecure_skip_verify` is set.
  - `topology_stale` if the Publisher could not be asked for the node list. The service then works with the last stored list.
  - `paused until=... reason=access rejected` while the cluster waits after a rejected login or a missing role (see [Access rejected](#access-rejected)).
- `node <cluster>/<node>`: two lines per node.
  - The first line shows `reachable`, `last_listing`, `queue` (files waiting), `oldest_sdl_queue` (age of the oldest waiting SDL file), `sdl_alarm`, the number of suspected and confirmed SDL gaps, and `sdl_horizon`.
  - The second line shows files and bytes stored, failed attempts, and counts of lost, ingested and evicted files, and downloads.
  - A line `error=...` appears if the node has a recent error.
  - A line `services checked=<time> <service>=<status> ...` appears once AST has been asked for the node. See the next section.

SDL (Signal Distribution Layer) files are the trace files that hold call data. CUCM overwrites them after about 10 minutes, so a file that waits too long is lost. `sdl_alarm` compares the age of the oldest waiting SDL file with the time CUCM needs to overwrite them (the horizon, or `sdl_deadline` until a measurement exists). A suspected gap is a missing sequence number. It becomes confirmed if the next full listing lacks it too.

**Throttling.** An HTTP 503 answer, or a SOAP fault whose text the service reads as throttling, makes the service back off. A failed listing is retried after a fixed 30 seconds, and a throttled node gets one download at a time for 5 minutes. The fault texts that CUCM uses for throttling are not verified. A throttling fault that does not match the service's text may be handled as an ordinary error.

### Service states from AST

AST reports a status number per service. `status` shows it as it is for the configured services that AST knows (`Cisco CallManager`, `Cisco CTIManager`, `Cisco Tomcat`). `Cisco Audit Logs` has no AST service and is not shown.

| Status | Meaning |
|---|---|
| 0 | down |
| 1 | up |
| 2 | not activated |
| 3 | stopping |
| 4 | starting |
| 5 | down by admin |

Example, with invented names:

```text
node test/h1: services checked=2026-11-12T10:00:00Z Cisco CallManager=1 Cisco CTIManager=2 Cisco Tomcat=1
node test/h2: services checked=2026-11-12T10:00:00Z Cisco CallManager=1 Cisco Tomcat=1
node test/h2: services_stale error=AST host return code 16
```

- `services_stale error=<text>` means the latest check had no current data for that node. The states in the line above are the last known ones. The text is the error of the call, `AST gave no entry for the node`, or `AST host return code <n>`. A failed service check does not make the topology stale.
- In the JSON output, the node entry has the fields `services`, `services_checked_at` and `services_error`.
- A node that was never checked prints no `services` line.

**A service that is not activated on a node is not listed there.** If AST reports status 2 for a configured service on a node, the service does not list that service on that node. A stopped service (status 0, 3, 4 or 5) is still listed, because it still holds its last logs. If AST has no current data for the node, every configured service is listed. Files already queued are still downloaded. The service logs one INFO line when a service enters or leaves this state, with `cluster`, `node` and `service`:

- `service not activated on the node, not listed`
- `service listed again`

Other lines about this:

| Level | Message | Meaning |
|---|---|---|
| WARN | `service states not refreshed, every service is listed` | The AST service call failed. |
| WARN | `AST host matches no node, its services are ignored` | AST named a host that is not in the node list. |
| WARN | `service list empty, configured services not checked` | `listNodeServiceLogs` named no service for the node. A Subscriber asked directly does this. No per-service warning follows. |
| WARN | `service not offered by the node` | `listNodeServiceLogs` does not offer a configured service on the node. |
| WARN | `service list unavailable` | The Publisher call failed, and so did the call to the node itself (or the node is the Publisher). The attribute `error` has the cause. |
| WARN | `service list names no node, ignored` | The Publisher answered a block whose name matches no node. The attribute `name` has the name. |
| INFO | `node list taken from another node` | The Publisher did not answer, and a Subscriber did. |

Docker `health` stays green during a volume hold or a cluster pause. Check `status` and the logs.

### JSON output

`status --json` prints one JSON object. Its layout is fixed, so scripts can rely on it:

- Keys are in snake_case, for example `oldest_open_age_seconds`.
- Ages and horizons are numbers of seconds. Their keys end in `_seconds`.
- Times are RFC 3339 in UTC, for example `2026-11-12T10:00:00Z`. A time that was never set is left out of the object. These are the optional times: `generated_at`, `heartbeat_at`, `disk.since`, `disk.checked_at`, `sweep.at`, `topology_at`, `paused_until`, `last_listing_at` and `services_checked_at`.
- Lists are `[]` when empty, never `null`.
- Text fields, such as `error`, are `""` when there is nothing to report.

The top-level keys are:

| Key | Content |
|---|---|
| `generated_at`, `heartbeat_at` | The time of the report and of the last heartbeat. |
| `disk` | `level`, `free_bytes`, `since`, `checked_at`, `error`. |
| `sweep` | `at`, `ingested`, `evicted`, `failed`, `purged_rows`, `pruned_dirs`, `error`. |
| `clusters` | One object per cluster, with the keys `name`, `insecure_skip_verify`, `pending`, `failed`, `stored`, `lost`, `ingested`, `evicting`, `evicted`, `stored_bytes`, `oldest_open_age_seconds`, `oldest_stored_age_seconds`, `topology_at`, `topology_error`, `paused_until`, `pause_reason`. |
| `nodes` | One object per node, with the keys `cluster`, `name`, `usage`, `reachable`, `error`, `last_listing_at`, `queue_length`, `oldest_sdl_queue_age_seconds`, `sdl_alarm`, `sdl_gaps_suspected`, `sdl_gaps_confirmed`, `sdl_horizon_seconds`, `services`, `services_checked_at`, `services_error`, `stored`, `lost`, `ingested`, `empty`, `evicted`, `downloads`, `failed`, `live`. |

The meaning of each cluster and node key is the same as in the text output above. Some keys hold objects:

- `stored`, `lost`, `ingested`, `empty`, `evicted` and `downloads` are objects with `files` and `bytes`. `ingested` also counts the empty versions that are never stored, so an empty version is counted in both `ingested` and `empty`. Its `bytes` are 0.
- `failed` is the number of failed files of the node.
- `services` is a list of objects with `name` and `status`. The status numbers are those of the table in [Service states from AST](#service-states-from-ast).
- `live` is an object with `files`, `generations`, `bytes`, `fetches`, `fetched_bytes`, `appended_bytes`, `generations_started`, `mismatches`, `removed`, `vanished`, `orphans`, `unterminated`, `incomplete` and `errors`. Each entry of `errors` has `remote_path` and `error`.

## Access rejected

If CUCM rejects the login (HTTP 401 or 403), or the user lacks a role (the fault `... is not authorized to access ...`), the service stops every request of that cluster at once, so that repeated bad logins cannot lock the account. The cluster then pauses for 15 minutes. The pause survives a restart, so a restart loop does not repeat the bad login. Other clusters are not affected.

| Level | Message | Meaning |
|---|---|---|
| ERROR | `access rejected, cluster paused` | The pause begins. The attributes are `cluster`, `until` and `error`. |
| WARN | `cluster still paused after an access rejection` | The service started while a stored pause was still running. The attributes are `cluster` and `until`. |

The end of the `error` attribute says what is wrong:

| Answer of CUCM | End of `error` |
|---|---|
| HTTP 401 | `status 401, user name or password rejected` |
| HTTP 403 from AST | `status 403, the CUCM user needs the role Standard CCM Admin Users` |
| HTTP 403 from the log collection API | `status 403, the CUCM user needs the roles Standard CCM Admin Users and Standard SERVICEABILITY` |
| Fault for `logcollectionservice2` | `not authorized to access logcollectionservice2, the CUCM user needs the role Standard SERVICEABILITY` |
| Fault for another service | `not authorized to access <service>, check the roles of the CUCM user` |

If `Standard SERVICEABILITY` is missing, the login works but every log collection call gets the SOAP fault `<userid> is not authorized to access logcollectionservice2`. The service treats this like a rejected login. It logs one ERROR, `access rejected, cluster paused`, with an `error` attribute that ends in `not authorized to access logcollectionservice2, the CUCM user needs the role Standard SERVICEABILITY`. `status` shows `paused until=... reason=access rejected`. Nodes are not shown as unreachable and no `listing failed` lines appear. Add the role, then wait for the pause to end. Because CUCM caches rights for a while, the first try after the 15-minute pause can fail again. The service then pauses again for 15 minutes.

After the pause, requests go out one at a time until one succeeds. Fix the user name, the password or the roles before the pause ends. A restart does not shorten the pause. If the password changes later, a few requests that are already running can still fail with a bad login before the stop takes effect.

## The incident capture

The incident capture is experimental. It copies the raw SDL files and call logs of one time window into a folder of its own, so that you can examine a single incident after the Elastic Agent has read and deleted the files. It is built and tested offline, and it has not yet been verified on a real system. It runs only when you start it.

### Switch it on

The capture is off while `archive_dir` is empty. To switch it on:

1. Set `archive_dir` in the configuration, as in `deploy/config.example.yaml`:

   ```yaml
   archive_dir: /archive
   capture_max_age: 168h   # default
   capture_max_gb: 10      # default
   ```

2. Mount a volume at that path. `deploy/compose.yaml` mounts the volume `archive` (or `${CUCM_ARCHIVE}`) at `/archive`, and the image creates `/archive` for the user of the service.

`archive_dir` must be an absolute path and must not be, contain or lie inside `data_dir` or `state_dir`. The configuration is otherwise rejected with exit code 78.

### Start a capture

```sh
docker compose exec downloader /usr/local/bin/cucm-downloader capture \
  --config /etc/cucm-downloader/config.yaml \
  --cluster test \
  --from 2026-11-19T10:00:00+01:00 --to 2026-11-19T10:30:00+01:00 \
  --node cucm2
```

| Option | Meaning |
|---|---|
| `--from`, `--to` | Required. The window, as RFC 3339 times with an offset such as `+01:00` or `Z`. `--from` must lie before `--to`. Both ends are included. |
| `--cluster` | The cluster name from the configuration. Optional if exactly one cluster is enabled. |
| `--node` | One node by name, as `status` shows it. Without it, all nodes of the cluster. |
| `--config` | The configuration file. Default `/etc/cucm-downloader/config.yaml`. |

The capture takes the SDL files of `Cisco CallManager` and `Cisco CTIManager` and the closed call logs (`calllogs_*.gz`) of `Cisco CallManager` whose time range overlaps the window. It decides this from the times the service recorded, with a margin: a file near the edge is included rather than missed. A file still in the buffer is copied from there. A file the Agent has already read and deleted is fetched again from CUCM, if CUCM still lists the same file with the same date and size. This works only within the time CUCM keeps the file before it overwrites it. The capture only reads the state database and the buffer, and writes only below `archive_dir`.

The capture writes JSON log lines to standard output. `capture started` shows the cluster, node, window, number of files and planned bytes. `capture done` shows the folder, and the counts `copied`, `fetched` and `missing` and the `bytes`.

### The result

The result is the folder `<archive_dir>/capture-<YYYYMMDDTHHMMSSZ>-<cluster>/`. The time in the name is the start of the capture in UTC. It holds:

- `capture.json`: the cluster, node, window, creation time, the counts `copied` and `fetched`, the `bytes`, and the list `missing`. Each missing file has `node`, `service`, `name` and `reason`. It never holds file content.
- `logs/<cluster>/<node>/<service>/<day>/...`: the files, decompressed and named as in the buffer.

A file the capture cannot get is listed in `missing` and logged as the warning `capture file missing`. It is no error. The reason is `lost` (the service never obtained the file), `no longer on CUCM`, or the error text of the failed call.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | The capture is complete. Files may still be listed as missing, so read `capture.json`. |
| 1 | The capture failed and its folder was removed. Causes: no file overlaps the window, the capture is larger than the size limit, another capture or the removal of old captures holds the archive (try again later), CUCM rejected the login, a failure to read the state database or to write the archive, an interruption, or no or several enabled clusters without `--cluster`. The reason is printed to standard error. |
| 2 | Usage error: an unknown option, a missing or malformed `--from` or `--to`, or an extra argument. |
| 78 | The configuration is invalid, `archive_dir` is not set (the capture is off), or a storage area is not writable. |

### Automatic deletion

The running service (`run`) deletes a capture when its age, counted from the time in the folder name, reaches `capture_max_age` (default `168h`, seven days). It checks once a minute during its sweep, logs each removal as `capture removed` with the folder name and the age, and also removes unfinished `.partial-` folders of that age. If a capture is running, the removal waits for the next sweep. Only the service removes captures: without a running service, they stay. To remove one earlier, delete its folder by hand.

### Size limit

`capture_max_gb` (default 10, a whole number of at least 1; 1 GB is 1,000,000,000 bytes) limits the size of one capture. The capture checks the planned size first and the written size again while it works. If the limit is exceeded, the capture fails with exit code 1 and leaves nothing behind. Narrow the window or raise the limit. The limit applies to one capture. It does not limit the whole volume, so several captures within `capture_max_age` can add up to more.

### Data protection

A capture holds raw SIP messages with phone numbers, URIs and IP addresses. It is the only place where the service keeps personal data longer than `buffer_max_age`. Use it only for a single case, and let it expire. The archive and capture folders are created with the rights `0750` and the files with `0640` (the `logs/` folder inside a capture gets `0770`, as in the buffer, subject to the umask). The capture logs the window, cluster, node and counts of files, never file content. The warning `capture file missing` names the node, service and file name with the reason.

**The Elastic Agent must never read the archive.** Do not mount `archive_dir` into the Agent container and do not add it to an Agent path or policy.

### Limits

- A call log whose stored name has no stamp can be missed after an outage of the service.
- An open call log (`.gzo`) is never captured. A call log that closes more than 24 hours after the end of the window is missed.
- Clock skew between CUCM and the host shifts the edges of the window.
- A file deleted from the buffer comes back only within the CUCM overwrite horizon.

## Metrics

Once a minute the service writes one JSON line to standard output with `"event":"metrics"`. The Elastic Agent reads it with the other logs of the container. Counters are cumulative and come from the state database, so a restart does not reset them. Rates are derived in Kibana.

The line has three levels:

| Level | Fields |
|---|---|
| `instance` | `buffer_files`, `buffer_bytes`, `free_bytes`, `disk_level`, `paused`, `volume_verified` |
| `clusters[]` | `name`, `nodes_known`, `nodes_reachable`, `enabled_services`, `insecure_skip_verify`, `topology_stale`, `paused`, `nodes[]` |
| `clusters[].nodes[]` | `name`, `reachable`, `stored`, `lost`, `ingested`, `empty`, `evicted` (each with `files` and `bytes`), `failed`, `last_listing_at`, `queue_length`, `oldest_sdl_queue_age_seconds`, `sdl_gaps_suspected`, `sdl_gaps_confirmed`, `active_downloads`, `mean_download_millis` |

To see them, filter the container log for `metrics`:

```sh
docker compose logs downloader | grep '"event":"metrics"'
```

## Build and test

The Go module is `github.com/drmxxxxx/cucm-downloader/download`, built with Go 1.26.12. You need no local Go installation. Everything can run through the pinned Docker image on any Docker engine. From the repository root in a POSIX shell:

```sh
docker run --rm \
  -v "$(pwd)/download:/src" \
  -v cucm-gomod:/go/pkg/mod -v cucm-gocache:/root/.cache/go-build \
  -w /src golang:1.26.12-alpine \
  sh -c 'apk add -q --no-cache build-base && CGO_ENABLED=1 go test -race -shuffle=on -count=1 -gcflags=modernc.org/...=-d=checkptr=0 ./...'
```

In Git Bash on Windows, use `$(pwd -W)` instead of `$(pwd)` and set `MSYS_NO_PATHCONV=1`. `go test -race` needs cgo, and the pinned image has no compiler, so the command installs `build-base` inside the throwaway container and sets `CGO_ENABLED=1`.

The `-gcflags` option turns off checkptr for `modernc.org/...`, the pure-Go SQLite. With `-race`, checkptr made the SQLite-bound packages about 3 times slower. Our module imports no `unsafe`, which a repository guard checks, so checkptr adds nothing for our own code. CI uses the same flag.

SQLite in tests belongs under `t.TempDir()` inside the container, not on a bind mount from the host.

The service targets Linux. The code builds on other systems, but `spool.FreeBytes`, the service umask, the service lock and the capture lock exist only for Linux. On another system they return an error that wraps `errors.ErrUnsupported`, and the `capture` command refuses to run.

### Secret scan before each commit

CI scans the full history with gitleaks. To catch a secret before it is committed, turn on the hook once per clone:

```sh
git config core.hooksPath .githooks
```

The hook scans the staged changes with the same gitleaks version and settings as CI. It uses a local `gitleaks` if one is on `PATH`, otherwise the pinned Docker image, and stops the commit if neither is available.

Inline `gitleaks:allow` comments have no effect, so an exception to the scan is an exact-value entry in `.gitleaks.toml`, which is reviewed like any other code.

## CI and releases

Two GitHub workflows in `.github/workflows/` check the code and publish the image:

- [`ci.yml`](../.github/workflows/ci.yml) runs the checks listed in [Continuous integration](../CONTRIBUTING.md#continuous-integration) on every pull request and on every push to `main`. A daily run on `main` also builds the image and scans it.
- [`release.yml`](../.github/workflows/release.yml) builds and publishes the image when a tag `v<major>.<minor>.<patch>` is pushed. Release commits and tags are pushed by the maintainer's release process.

A release tag runs these steps in order. A failing step stops the release before the push:

1. The checks of `ci.yml` run on the tag commit.
2. The version of the tag must equal the image tag that `deploy/compose.yaml` names for the downloader.
3. The image is built for `linux/amd64`, with the labels `version`, `revision` and `created` (see [Image labels](#image-labels)).
4. The labels and the notices file of the built image are checked.
5. [Trivy](#vulnerability-scan) scans the image.
6. The workflow stops if the version is already on Docker Hub.
7. The image is pushed to Docker Hub as `docker.io/drmxxxxx/cucm-downloader:<version>`, and a GitHub release is created for the tag.

The rules for the published images are these:

- Only the version tag is pushed. There is no `latest` tag.
- A version that is on Docker Hub is never overwritten.
- The GitHub release notes of the tag give the digest reference of the pushed image, for example `docker.io/drmxxxxx/cucm-downloader@sha256:<digest>`. Use the digest to run exactly the image that was checked.

## Image labels, notices and vulnerability scan

### Image labels

The image carries the labels below. To list them, run `docker image inspect --format '{{json .Config.Labels}}' <image>`.

| Label | Value | Set by |
|---|---|---|
| `buffer-contract` | `6` (release 0.9.0) | `Dockerfile` |
| `org.opencontainers.image.title` | `cucm-downloader` | `Dockerfile` |
| `org.opencontainers.image.description` | `Copies log files from Cisco Unified Communications Manager clusters to a local buffer for an Elastic Agent` | `Dockerfile` |
| `org.opencontainers.image.source` | `https://github.com/DrMxxxxx/cucm-downloader` | `Dockerfile` |
| `org.opencontainers.image.url` | `https://github.com/DrMxxxxx/cucm-downloader` | `Dockerfile` |
| `org.opencontainers.image.documentation` | `https://github.com/DrMxxxxx/cucm-downloader/blob/main/download/README.md` | `Dockerfile` |
| `org.opencontainers.image.licenses` | `Apache-2.0` | `Dockerfile` |
| `org.opencontainers.image.version` | The release version without the `v`, for example `0.9.0` | Release workflow (`docker build --label`) |
| `org.opencontainers.image.revision` | The full commit SHA of the release tag | Release workflow |
| `org.opencontainers.image.created` | The commit time in UTC, in the form `YYYY-MM-DDTHH:MM:SSZ` | Release workflow |

The release workflow sets the last three labels. A plain `docker build` of this module does not set them. Before it pushes a release image, the workflow checks all labels and the notices file of the built image against the expected values.

### Third-party notices

`download/THIRD_PARTY_NOTICES.txt` contains the licence texts of the Go toolchain and of every Go module that the release binary links (`linux/amd64`, cgo off). Each module has a heading `Module <path> <version>`, followed by its licence files: the files whose names start with `LICENSE`, `LICENCE`, `COPYING`, `NOTICE`, `PATENTS` or `AUTHORS`. The file is generated. Do not edit it by hand. The image copies it to `/usr/share/doc/cucm-downloader/THIRD_PARTY_NOTICES.txt`.

Regenerate the file after a change of `download/go.mod`, `download/go.sum` or the Go version. From the repository root, run:

```sh
sh scripts/ci/third-party-notices.sh
```

The script needs Go and a POSIX shell. To run it in the pinned Go image instead, use the same settings as in "Build and test":

```sh
docker run --rm \
  -v "$(pwd):/w" -v cucm-gomod:/go/pkg/mod \
  -w /w golang:1.26.12-alpine \
  sh scripts/ci/third-party-notices.sh
```

In Git Bash on Windows, use `$(pwd -W)` instead of `$(pwd)` and set `MSYS_NO_PATHCONV=1`.

CI runs the check on every pull request and on every push to `main`, with `--check` in place of the regenerate command:

```sh
sh scripts/ci/third-party-notices.sh --check
```

The check exits with 0 when the file is current. It exits with 1 and prints the regenerate command when the file is out of date. A linked module without a `LICENSE`, `LICENCE` or `COPYING` file also makes the script exit with 1, and the message names the module.

### Vulnerability scan

Two scans check the image for known vulnerabilities with Trivy 0.77.0:

- The release workflow scans the release image after the build and before the push. A fixable HIGH or CRITICAL finding that the allowlist does not accept stops the release, and the image is not pushed.
- The `image-scan` job of [`ci.yml`](../.github/workflows/ci.yml) scans the image of the default branch once a day and on a manual start. A failing scan marks the job as failed. It does not block a push.

The scanner image is pinned by version and digest in `scripts/ci/scan-image.sh`. Trivy has no access to the Docker socket or to the host files. Its only network access is the download of its vulnerability database.

To scan an image by hand, with Docker on the `PATH`:

```sh
sh scripts/ci/scan-image.sh cucm-downloader:scan
```

The script prints two tables. The first lists all findings of all severities, including findings that have no fix yet. The second applies the gate. The script exits with:

| Exit code | Meaning |
|---|---|
| 0 | No fixable HIGH or CRITICAL finding outside the allowlist. |
| 1 | A fixable HIGH or CRITICAL finding that the allowlist does not accept, or a Docker or Trivy step failed. |
| 2 | No image reference was given. |

Findings without a fix are shown in the first table only. They never fail the gate.

### Accepting a finding

The allowlist is `.trivyignore.yaml` in the repository root. It uses the ignore file format of Trivy. It starts with `vulnerabilities: []`. Add one entry for each accepted finding:

```yaml
vulnerabilities:
  - id: CVE-YYYY-NNNNN
    statement: The vulnerable function is not called by cucm-downloader.
    expired_at: 2027-03-01
    purls:
      - pkg:golang/example.test/module@v1.2.3
```

| Field | Required | Meaning |
|---|---|---|
| `id` | yes | The vulnerability ID, for example a CVE number. |
| `statement` | yes | The reason why the finding is accepted. |
| `expired_at` | yes | The date, `YYYY-MM-DD`, after which the entry no longer matches. Use a date at most 90 days after the day the entry is added. |
| `purls` or `paths` | where possible | Limits the entry to one package URL or file path. The same ID in another package still fails the gate. |

An expired entry stops matching, so the scan fails again once the date in `expired_at` has passed. It stays failing until the finding is fixed or the entry is renewed with a new statement. A change of the allowlist is reviewed like other code.
