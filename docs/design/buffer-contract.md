# Buffer contract 6

This document is the single specification of the handover between the Downloader and any reader of its buffer, such as the Elastic integration. The Downloader is the producer and owns the contract. A reader may rely on everything written here and on nothing else.

**Change from contract 5 (contract 6).** There are four changes:

1. The producer never stores a file with other content under a stored path it still records (section 2.2). Contract 5 used a name again for other content as soon as a delete had freed it. A reader can therefore identify a stored file by its path (section 4, rule 3).
2. The producer does not store a file of 0 bytes (sections 1 and 3). Contract 5 stored a valid gzip of empty content as an empty file.
3. Section 3 states when a reader that deletes must remove a file, and section 4, rule 3 how a reader identifies a stored file.
4. Section 7 states that a failed or interrupted append can leave an incomplete last line in a live file. The producer never appends to such a file again (section 7.2), and a reader must not emit bytes after the last line feed (section 7.7, rule 4).

These are unchanged: paths, `<dir>`, the stamps `~h` and `~a`, the format of the collision suffix, rights, retention and the `live/` paths. Files that are in the buffer at the upgrade stay as they are. An empty file stored under contract 5 stays until a reader deletes it or `buffer_max_age` removes it. A reader moves to path identity (section 4, rule 3) once its producer runs contract 6, not before: under contract 5 a freed path can hold other content, which a reader with path identity can read from the offset it kept for the old file.

**Change from contract 4 (contract 5).** There are two changes:

1. A closed call log is stored in full in `logs/` under sections 1 to 6, also when its content continues a live copy (section 7.6). Contract 4 left such a file out of `logs/`. The producer stores the same bytes it checked against the live copy. `live/` is a preview, and `logs/` is the store of record for call logs. A reader that reads both areas must remove the lines that repeat across them (section 7.7, rule 10). Section 7.6 names the cases in which a closed call log is not in `logs/`.
2. A file whose first line is an application audit header, `HH:MM:SS.mmm HDR|MM/DD/YYYY`, gets the audit stamp `~a` with a map of its day changes in its name (section 2.3).

For a reader of `logs/` only, the `~a` names are the only change, and it now finds every closed call log there. These are unchanged: paths, `<dir>`, the `~h` stamp, the collision suffix, rights, retention and the `live/` paths. Files that are in the buffer at the upgrade stay as they are. An audit file stored under contract 4 has no `~a`, and a call log that contract 4 left out of `logs/` is not stored later.

**Change from contract 3 (contract 4).** Contract 4 added the area `live/` for growing files: the active call logs (`calllogs_*.txt.gzo` of `Cisco CallManager`) and Tomcat `catalina.out` (all four Tomcat folders), see section 7. It left a closed call log whose content the producer had already appended to a live file out of `logs/`; contract 5 takes this back. The Downloader writes `live/` only for a service with `live_include` in its configuration.

**Change from contract 2 (contract 3).** A closed file whose listed name ends in `.gz` is stored decompressed, under its listed name without `.gz` (sections 1 and 2). Its stamp and collision suffix go before the last extension of that name, and `<sha8>` is taken from the decompressed bytes. Paths, `<dir>`, rights, retention and the stamp format are unchanged. Files stored under contract 2 that are still in the buffer when the Downloader is upgraded stay as they are, gzipped and named `.gz`, until a reader deletes them or `buffer_max_age` removes them, so for up to `buffer_max_age` after the upgrade a reader can still meet contract 2 `.gz` files. The Downloader does not download them again.

History: contract 2 added `<dir>` (section 1.1) to contract 1. A file without `<dir>` is stored as in contract 1. Contract 3 stored closed `.gz` files decompressed. Contract 4 added `live/`. Contract 5 stores every closed call log in `logs/` and adds the audit stamp `~a`. Contract 6 never stores other content under a recorded path and stores no file of 0 bytes.

Contract 6 covers `logs/` (sections 1 to 6) and `live/` (section 7).

| | |
|---|---|
| Producer | `download/internal/spool` (`Put`, `head.go` and `audit.go`), with `download/internal/logsync` and `download/internal/state` for the recorded paths and empty files |
| Readers | The Elastic Agent input `filestream`, and the ingest pipelines of the Elastic integration package `cucm` |
| Change rule | A change to a rule below that a reader could notice gets a new contract number. A reader must not guess. |

## 1. Paths

```
<data>/logs/<cluster>/<node>/<service>/<YYYY-MM-DD>/[<dir>/]<name>
```

| Part | Rule |
|---|---|
| `<cluster>`, `<node>` | ASCII identifiers: `^[A-Za-z0-9][A-Za-z0-9._-]*$`. `<node>` is the node name CUCM reports (AST `HostName`), as it is. |
| `<service>` | The service name with its spaces removed (`Cisco Audit Logs` gives `CiscoAuditLogs`), same ASCII pattern |
| `<YYYY-MM-DD>` | The UTC date of storage. It is **not** the date of the file head. |
| `<dir>` | Optional. The folder of the file on the node, relative to the log root of its service (section 1.1). One to four segments. |
| `<name>` | The stored name, built from the base name, see section 2 |

- A file whose listed name ends in `.gz` (lower case, as CUCM lists it) is stored decompressed. All gzip members are decoded, one after the other, and nothing else is changed: no charset conversion and no line changes. This applies to every service. A valid gzip stream of empty content is not stored (section 3).
- A `.gz` file whose content is not valid gzip, or fails to decode, is never stored. The producer counts it as a failed attempt and retries it.
- Every other file, including one ending in `.GZ` or another case, is stored with the bytes CUCM delivered.
- The base name is the listed name without its final `.gz` (for every other file, the listed name). A closed file therefore keeps the extension before `.gz`, for example `.txt`, so a path glob on that extension matches.
- A base name is at most 190 bytes before a stamp or suffix is added. It may hold valid non-ASCII UTF-8. Names that are not valid UTF-8 are never stored.
- A name is not unique over time. CUCM can reuse a name. The **stored path is the identity** of a file. A reader must never use the bare remote name as identity and must not assume sequence numbers are unique.
- A CUCM server that is renamed (System > Server in CM Administration) is a new `<node>`. The first listing of a new node is a full one, so the producer fetches every file the node still lists (`max_lookback` limits only the later, regular listings) again and stores them under the new node folder, so a reader sees that content a second time. Deduplicating it is up to the reader. This is no rule change; it follows from the stored path being the identity.
- The depth below the day folder is 0 or more folders. A reader must not assume a fixed depth.
- `<data>/.tmp/` (files in progress, mode `0700`) and `<data>/.volume-id` are outside the contract. A reader must not read them.

### 1.1 Log root and `<dir>`

Each service in this table has a fixed log root on the node. The root is part of the contract: adding, removing or changing a row changes stored paths and needs a new contract number.

| Service (configuration name) | Log root on the node |
|---|---|
| `Cisco CallManager` | `/var/log/active/cm/trace/ccm/sdl/` |
| `Cisco CTIManager` | `/var/log/active/cm/trace/cti/sdl/` |
| `Cisco Tomcat` | `/var/log/active/tomcat/logs/` |
| `Cisco Audit Logs` | `/var/log/active/audit/` |

`<dir>` is the folder part of the file's absolute path on the node after the log root, without leading or trailing `/`. There is no `<dir>`, and the file is stored directly in the day folder as in contract 1, when:

- the file lies directly in the log root,
- the service has no row in the table,
- the absolute path does not start with the log root,
- or `<dir>` breaks a rule below.

Rules for `<dir>`:

- Each segment matches `^[A-Za-z0-9][A-Za-z0-9._-]*$`. So there are no empty segments, no `.` or `..`, no spaces and no non-ASCII bytes.
- At most 4 segments and at most 64 bytes in total, separators included.
- A file whose `<dir>` would break a rule is stored without `<dir>`, and the producer logs a warning that names the file. It is never dropped for this reason.

The log roots were taken from a CUCM 15.0.1 test system. There, Tomcat has the folders `axl-tomcat`, `ssosp-tomcat` and `uds-tomcat` below its root, and the audit logs have `AuditApp` and `vos`. The SDL files of CallManager and CTIManager lie directly in their roots, so their paths do not change from contract 1.

## 2. Name of a stored file

The stored name is built from the base name (section 1) in up to two steps. Both put their part before the last extension.

```
<stem> [stamp] [collision suffix] <last extension>
```

| Part | Format | When |
|---|---|---|
| Stamp | `~h<YYYYMMDD>T<HHMMSSmmm><+\|-><HHMM>`, always 25 bytes | The file starts with a valid file head and the stamped name is at most 190 bytes |
| Audit stamp | `~a<YYYYMMDD>T<HHMMSSmmm>` (20 bytes), followed by zero or more map entries `_<offset>-<days>` | The file starts with a valid audit header, every later header is valid, and the stamped name is at most 190 bytes (section 2.3) |
| Collision suffix | `~<sha8>` | A file with this name but different content is already stored in the same folder (the day folder, or `<dir>` below it), or was stored there earlier and the producer still records it (at least 14 days) |

A name carries at most one stamp: `~h` (section 2.1) or `~a` (section 2.3).

The last extension is the part of the base name from its last dot (`.txt` for the listed name `SDL001_100_000359.txt.gz`, whose base name is `SDL001_100_000359.txt`). A base name without a dot has no extension, and the parts go at its end.

Example: the listed name `SDL001_100_000008.txt.gz` becomes `SDL001_100_000008~h20190314T085030400+0000.txt`.

### 2.1 Stamp

The first line of an SDL file, the file head, holds the date, the time and the UTC offset of the file, for example `|FileHead |UTC:+00:00,Date: 2019/03/14,`. A record line holds only the time of day, so the pipeline has no other source for the date. The stamp carries the head in the name.

| Field | Meaning |
|---|---|
| `~h` | Marker |
| `YYYYMMDD` | Date of the head |
| `T` | Separator |
| `HHMMSSmmm` | Time of the head with milliseconds |
| `+` or `-` | Sign of the UTC offset |
| `HHMM` | Offset hours and minutes |

Rules that decide whether a file gets a stamp:

- The producer reads the first 256 bytes of the stored content, which for a `.gz` file is the decompressed content. The head line must start at byte 0 and its date, ending with the comma after `Date: YYYY/MM/DD`, must end within these 256 bytes.
- The head line has the form `<seq> |HH:MM:SS.mmm |FileHead |UTC:<+|->HH:MM,Date: YYYY/MM/DD,`. Spaces around the bars and after `Date:` and the comma may vary or be missing.
- The values must be real: month 1 to 12, a day that exists (leap years count), hour 0 to 23, minute and second 0 to 59, offset minutes 0 to 59, and an offset of at most 14:00 in either direction. Anything else is no head.
- Every file is judged by its content, not by its name, service or folder. A file without a valid head is stored with its plain name. This is no error.
- If the stamped name would be longer than 190 bytes, the plain name is kept. Base names of up to 165 bytes get the stamp.
- The same content always gives the same stamp, so a repeat of an identical file is reuse and not a new file.
- The stamp is not rewritten later. The bytes, the folders and the day folder (UTC storage date) are not changed by it.

Verified on a CUCM 15.0.1 test system: closed SDL files were stamped with the offset of their head, checked on the decoded content.

### 2.2 Collision suffix

- `<sha8>` is the first 8 hex digits of the SHA-256 of the stored bytes, which for a `.gz` file are the decompressed bytes. It follows the stamp, if there is one, and comes before the last extension.
- If that name is also taken by other content in the same folder, 16 hex digits are used, then all 64. The longest possible name is 190 + 1 + 64 = 255 bytes.
- The first file with a name in a folder keeps the plain (stamped) name. Only later versions with other content get a suffix. A file is never overwritten.
- A name counts as taken by other content while a file with other bytes lies there, and also after that file was deleted, as long as the producer still records it. The producer records a stored file for at least 14 days after a reader deleted it or the producer removed it, and as long as CUCM still lists its version. A name that a delete freed is used again only for the same bytes. A day folder receives files only on its UTC day, so a stored path is in practice never used for other content. A file that the producer placed but could not record, for example after a crash between placing it and writing its record, is not covered: once a reader deleted it, its path can be used again for other content.
- Files in different `<dir>` folders never collide with each other, even with the same name and content.
- A decompressed file and a file listed without `.gz` that give the same stored name in the same folder follow the same rules: identical bytes are stored once, other bytes get the suffix.

### 2.3 Audit stamp

An application audit file (for example `AuditApp/Audit00000033.log` of `Cisco Audit Logs`) starts with a header line that holds the date. Its record lines hold only the time of day. When a file spans midnight, CUCM writes a further header with the new date between the last record of the old day and the first record of the new day. The audit stamp carries the first header and the positions of the day changes in the name.

```
~a<YYYYMMDD>T<HHMMSSmmm>{_<offset>-<days>}
```

| Field | Meaning |
|---|---|
| `~a` | Marker |
| `YYYYMMDD` | Date of the first header (written there as `MM/DD/YYYY`) |
| `T` | Separator |
| `HHMMSSmmm` | Time of the first header with milliseconds |
| `_<offset>-<days>` | One entry per day change, in file order. `<offset>` is the position of the first byte of that header line in the stored bytes, which equals filestream `log.offset` of that line. It is written in lower-case hex without leading zeros. `<days>` is the number of calendar days from the `~a` date to the date of that header, in decimal without leading zeros. |

The stamp has no UTC offset, because the header holds none. Example: in `Audit00000034~a20261120T221005250_40-1.log` the file starts on 2026-11-20 at 22:10:05.250, and the lines from byte 0x40 onward belong to 2026-11-21 (section 5.1, A2).

These rules decide the stamp:

- A header line starts at byte 0 or after a line feed. Its first 17 bytes are 2 digits, `:`, 2 digits, `:`, 2 digits, `.`, 3 digits, a space and `HDR|`. It is valid if the clock is real (hour 0 to 23, minute and second 0 to 59) and the next 10 bytes are `MM/DD/YYYY` with 2, 2 and 4 digits forming a real date (leap years count). The producer checks nothing after the date; the rest of the line belongs to the reader.
- The first line must be a valid header at byte 0. Anything else, including a UTF-8 byte order mark, means no stamp.
- Every later header is read in file order and compared with the previous header. The same date adds no entry. A later date adds an entry.
- There is no stamp at all in any of these cases:
  - the first line is not a valid header;
  - a later header is not valid, which includes one whose date is cut off by a line end or by the end of the file;
  - a date goes back;
  - the offsets do not strictly rise;
  - the base name contains `~a`;
  - the stamped name, without a collision suffix, would be longer than 190 bytes.
- The producer reads the whole stored content once, during the transfer. For a `.gz` file that is the decoded content.
- The stamp and its map go before the last extension, like `~h`. The collision suffix (section 2.2) follows the map. The longest name is still 190 + 1 + 64 = 255 bytes.
- The same content always gives the same name. The name is never rewritten. The stamp does not change the bytes, the folders or the day folder.
- Only closed files are stored in `logs/`. The newest audit file of a sequence is held back while it grows. Live files get no stamp (section 7.1). A file with a `~h` stamp never has `~a`.

A header is recognised by its line form only. If an audit record holds a line break followed by text in header form, the producer takes that line as a header. Whether CUCM escapes line breaks in audit records is not verified. The result stays deterministic:

- with an invalid date, or a date before the previous header, the file gets no stamp;
- with the same date it adds nothing;
- with a later date it adds a map entry, and the lines after it then get that wrong date.

Most audit files have one header, and files that span midnight have two. The day-change header sits between the last 23:59 record and the first 00:00 record. The stamp is verified on a test system (2026-11-25): a file with one midnight map entry, the map offset equals filestream `log.offset`.

## 3. Rights and immutability

| Item | Rule |
|---|---|
| Folders below `logs/`, including `<dir>` folders | Mode `0770` |
| Files | Mode `0640` |
| Group | 65532 (the Downloader runs as UID and GID 65532). The process umask must leave group write on folders. |
| Reader | Needs read on files and write on folders, because deleting a file needs folder write access. A reader that deletes mounts the buffer read-write. |

- A file is **complete and immutable** from the moment it is visible. The producer writes, and for a `.gz` file decompresses, in `.tmp/`, verifies the file and then hard-links it to its final name. A reader never sees a partial file, and a stored file is never changed or overwritten.
- Retention follows the reader. A reader that deletes a file confirms that it read it. The producer deletes an unread file when it is older than `buffer_max_age` (default 30 minutes).
- **Time to delete.** A reader that deletes after reading must remove a file well within `buffer_max_age` of its appearance. That time is the reader's scan interval, the time to read the file, the acknowledgement by the output and the grace period together. A stored file is complete and immutable, so a reader should close it at its end and not wait for inactivity; for filestream use `close.reader.on_eof: true`. Recommended grace period: 1 minute. With the filestream defaults (close after 5 minutes of inactivity, 30 minutes grace) the delete comes after the default `buffer_max_age` of 30 minutes, and files that were read are counted as unread evictions.
- The producer does not store a file of 0 bytes, for example a valid empty gzip: there is nothing to read, and a filestream reader never reads or deletes an empty file. The producer records such a file as handled (status `ingested`, counter `empty`), not as an unread eviction. An incident capture archive is outside this contract and keeps empty files.
- The producer removes empty folders, including empty `<dir>` folders, once their day is older than yesterday.

## 4. Reading the path and the name (rules for readers)

1. Split the path after the day folder, which is the fourth segment below `logs/` (`<cluster>/<node>/<service>/<YYYY-MM-DD>`). Do not search for the day folder by a date pattern elsewhere in the path. The last segment is the name, and the segments between the day folder and the name are `<dir>` (none at depth 0).
2. Take the stamp from the first `~h` in the name followed by exactly the 25-byte form. Remove it from the name before you read anything else, for example the `SDL<node>_<process>_<file>` numbers.
3. Keep the stored path, with `<dir>` and the stamp, as the identity of the file. The producer never stores a file with other content under a stored path it still records (section 2.2). With filestream, use `file_identity.path` and set `prospector.scanner.fingerprint.enabled: false`. The default fingerprint identity takes two files with the same first 1024 bytes for one file, for example two versions of one SDL file with a collision suffix. Before Elastic Agent 9.5 it also does not read a file smaller than 1024 bytes, so the producer removes such a file as unread after `buffer_max_age`.
4. A name without a valid stamp (`~h` or `~a`) has no head data. The reader estimates the date and marks the result.
5. The collision suffix may follow the stamp or the stem. Treat `~` after the numbers as the end of the file number.
6. During the switch from contract 2, a reader of contract 3 should still accept a `.gz` stored file (see the change paragraph). Such a file is gzipped and its stamp and collision suffix sit between `.txt` and `.gz`, as in contract 2. Otherwise the rules above are unchanged.
7. Take the audit stamp from the first `~a` in the name. It is valid only if the name, from that `~a` to its end, consists of these parts in order:
   - `~a`, 8 digits, `T`, 9 digits;
   - zero or more entries `_<hex>-<decimal>`, where hex is `[0-9a-f]`, both parts have no leading zeros, and neither is 0;
   - an optional collision suffix: `~` and 8, 16 or 64 lower-case hex digits;
   - the last extension, or nothing if the base name has none.

   In addition, the date and time must be real, and both the offsets and the days must strictly rise. Anything else means no valid stamp: the reader estimates the date and marks the result (rule 4). Remove the stamp and its map before you read anything else in the name. Informative pattern:

   ```
   ~a([0-9]{8})T([0-9]{9})((?:_[1-9a-f][0-9a-f]*-[1-9][0-9]*)*)(?:~(?:[0-9a-f]{64}|[0-9a-f]{16}|[0-9a-f]{8}))?(\.[^.]*)?$
   ```
8. The date of a line is the `~a` date plus the days of the last entry whose offset is at most the line's `log.offset`. The `~a` itself counts as the entry at offset 0 with 0 days. The time of day comes from the line.

## 5. Examples

The stored path is shown below `logs/`. The service names are examples; `CiscoSDLTrace` and `CiscoSyslog` have no log root. The day folder is the UTC storage date, here 2026-11-10 in every example, to show that it differs from the head date. B7, B8, B10 to B14, B16 and B17 are unchanged from contract 2. In the examples B1 to B6, B9, B15 and B18 the file is listed by CUCM under the shown base name plus `.gz`, and stored decompressed under the shown name. B13 and B14 have no stamp because their content has no audit header (section 2.3); an audit file with a valid header gets `~a`, see section 5.1. B19 is new in contract 6.

| ID | Stored path | Date, head time, offset |
|---|---|---|
| B1 | `lab/cucm1/CiscoSDLTrace/2026-11-10/SDL001_100_000359~h20261110T085030400+0530.txt` | 2026-11-10, 08:50:30.400, +05:30 (positive offset) |
| B2 | `lab/cucm1/CiscoSDLTrace/2026-11-10/SDL001_100_000360~h20261109T195030400-0500.txt` | 2026-11-09, 19:50:30.400, -05:00 (negative offset; the head date differs from the folder date, and 19:50 at -05:00 is 00:50 UTC on 2026-11-10) |
| B3 | `lab/cucm1/CiscoSDLTrace/2026-11-10/SDL001_100_000359~h20190314T085030400+0000.txt` | 2019-03-14, 08:50:30.400, +00:00 (a replayed file keeps its own date) |
| B4 | `lab/cucm1/CiscoSDLTrace/2026-11-10/SDL001_100_000359~h20190314T085030400+0000~3fa91c0d.txt` | 2019-03-14, 08:50:30.400, +00:00 (collision suffix after the stamp; B3 is the first version, this is a later one with other content; `3fa91c0d` is an example) |
| B5 | `lab/cucm1/CiscoSDLTrace/2026-11-10/SDLaaaa...aaaa~h20190314T085030400+0000.txt` | 2019-03-14, 08:50:30.400, +00:00 (base name of 165 bytes, listed name of 168 bytes, the stamped name has exactly 190 bytes) |
| B6 | `lab/cucm1/CiscoSDLTrace/2026-11-10/SDLaaaa...aaaa.txt` | no stamp (base name of 166 bytes, the stamped name would have 191 bytes, so the plain name is kept) |
| B7 | `lab/cucm1/CiscoTomcat/2026-11-10/catalina.out` | no stamp (`/var/log/active/tomcat/logs/catalina.out`, directly in the log root) |
| B8 | `lab/cucm1/CiscoTomcat/2026-11-10/catalina~7be0d412.out` | no stamp (a later version of B7 with other content: suffix before the last extension) |
| B9 | `lab/cucm1/CiscoSDLTrace/2026-11-10/SDL001_100_000361.txt` | no stamp (an SDL file whose first line is no valid head, for example month 13, or whose head ends after byte 256) |
| B10 | `lab/cucm1/CiscoSDLTrace/2026-11-10/SDLfile~h20190314T085030400+0000` | 2019-03-14, 08:50:30.400, +00:00 (a name without extension: the stamp goes at the end) |
| B11 | `lab/cucm1/CiscoTomcat/2026-11-10/axl-tomcat/catalina.out` | no stamp (`/var/log/active/tomcat/logs/axl-tomcat/catalina.out`; `<dir>` is `axl-tomcat`; does not collide with B7) |
| B12 | `lab/cucm1/CiscoTomcat/2026-11-10/axl-tomcat/catalina~5c0ffee1.out` | no stamp (a later version of B11 with other content: the suffix is decided within `axl-tomcat`) |
| B13 | `lab/cucm1/CiscoAuditLogs/2026-11-10/vos/vos-audit.log.1` | no stamp (`/var/log/active/audit/vos/vos-audit.log.1`; `<dir>` is `vos`) |
| B14 | `lab/cucm1/CiscoAuditLogs/2026-11-10/AuditApp/Audit00000002.log` | no stamp (`/var/log/active/audit/AuditApp/Audit00000002.log`; `<dir>` is `AuditApp`) |
| B15 | `lab/cucm1/CiscoTomcat/2026-11-10/sdltest/SDL001_100_000362~h20261110T085030400+0000~0badcafe.txt` | 2026-11-10, 08:50:30.400, +00:00 (a file with a valid head in a `<dir>`, with stamp and collision suffix: the content decides the stamp, not the service or folder; `sdltest` and `0badcafe` are examples) |
| B16 | `lab/cucm1/CiscoTomcat/2026-11-10/catalina.out` | no stamp (`/var/log/active/tomcat/logs/a b/catalina.out`: the segment `a b` holds a space, so `<dir>` breaks the rules and the file is stored without it, with a warning; this is the B7 path, so if B7 is already stored with other content, the name gets a collision suffix) |
| B17 | `lab/cucm1/CiscoSyslog/2026-11-10/messages` | no stamp (a service without a log root keeps contract 1 paths, whatever its folder on the node) |
| B18 | `lab/cucm1/CiscoSDLTrace/2026-11-10/SDLbbbb...bbbb.txt` | no stamp (listed name of 193 bytes, base name of 190 bytes; the stamp does not fit even with a valid head; under contract 2 this file was not stored) |
| B19 | `lab/cucm1/CiscoTomcat/2026-11-10/catalina~2d9e41a7.out` | no stamp (a later version of B7 with other content, stored after a reader deleted B7: the producer still records B7, so the plain name is not used again and the suffix is used; `2d9e41a7` is an example) |

In B5 and B6 `aaaa...aaaa` stands for a run of the letter `a` that makes the base name 165 or 166 bytes long (`SDL`, a run of `a`, `.txt`). In B18 `bbbb...bbbb` is a run of the letter `b` that makes the base name 190 bytes long (`SDL`, a run of `b`, `.txt`).

### 5.1 Audit stamp examples

All content is synthetic ASCII. Every line is 32 bytes including its line feed, so line n starts at byte 0x20·n. The folder is `logs/lab/cucm1/CiscoAuditLogs/2026-11-26/AuditApp/`; the day folder is the storage date.

| ID | Content (one line each) | Stored name |
|---|---|---|
| A1 | `18:47:27.000 HDR\|11/20/2026 hdr`, `18:47:28.000 REC\|record 0000001`, `18:47:29.000 REC\|record 0000002` | `Audit00000033~a20261120T184727000.log` |
| A2 | `22:10:05.250 HDR\|11/20/2026 hdr`, `23:59:59.900 REC\|record 0000001`, `00:00:00.000 HDR\|11/21/2026 hdr` (0x40), `00:00:00.100 REC\|record 0000002` | `Audit00000034~a20261120T221005250_40-1.log` |
| A3 | `23:00:00.000 HDR\|11/20/2026 hdr`, `23:59:59.000 REC\|record 0000001`, `00:00:00.000 HDR\|11/21/2026 hdr` (0x40), `00:00:01.000 REC\|record 0000002`, `23:59:59.000 REC\|record 0000003`, `00:00:00.000 HDR\|11/22/2026 hdr` (0xa0), `00:00:01.000 REC\|record 0000004`, `09:15:00.000 HDR\|12/01/2026 hdr` (0xe0), `09:15:01.000 REC\|record 0000005` | `Audit00000035~a20261120T230000000_40-1_a0-2_e0-11.log` (days in decimal, counted from the `~a` date, across a month end) |
| A4a | Content of A2. Base name of 165 bytes: `Audit`, 156 × `a`, `.log` | `Audit` + 156 × `a` + `~a20261120T221005250_40-1.log`, exactly 190 bytes, stamped |
| A4b | Content of A2. Base name of 166 bytes: `Audit`, 157 × `a`, `.log` | `Audit` + 157 × `a` + `.log`, no stamp (the stamped name would be 191 bytes) |
| A5 | `18:47:27.000 HDR\|11/20/2026 hdr`, `18:47:28.000 REC\|record 0000001`, `00:00:00.000 HDR\|11/31/2026 hdr` | `Audit00000037.log`, no stamp (November 31 does not exist) |
| A6 | `08:00:00.000 HDR\|11/20/2026 hdr`, `08:00:01.000 REC\|record 0000001`, `13:30:00.000 HDR\|11/20/2026 hdr` (0x40), `13:30:01.000 REC\|record 0000002`, `00:00:00.000 HDR\|11/21/2026 hdr` (0x80), `00:00:01.000 REC\|record 0000003`, `06:00:00.000 HDR\|11/21/2026 hdr` (0xc0), `06:00:01.000 REC\|record 0000004` | `Audit00000036~a20261120T080000000_80-1.log` (the same-day headers at 0x40 and 0xc0 add nothing) |
| A7 | A2 with its last line changed to `00:00:00.100 REC\|record 0000009`, stored after A2 in the same folder | `Audit00000034~a20261120T221005250_40-1~623b9c6b.log` (the collision suffix follows the map) |

## 6. Facts the producer and the reader check

| Where | What is checked |
|---|---|
| `download/internal/spool/head_test.go` and `contract_test.go` | Stamp format and place, positive and negative offsets, padding variants, invalid heads, the 256-byte limit, the 165 and 166 byte base names, the collision suffix after the stamp, reuse of an identical file, and B1 to B19 |
| `download/internal/spool/audit_test.go` and `contract_test.go` | Section 2.3: header shape and values, the BOM, every no-stamp case, same-day headers, hex offsets, days across a month end and a year end, the 190-byte limit with the map, the collision suffix after the map, headers split across writes, a `.gz` audit file, and A1 to A7 |
| `download/internal/spool/logdir_internal_test.go` and `contract_test.go` | The log root table, files directly in the root, paths outside the root, services without a root, every `<dir>` rule (segment pattern, `.` and `..`, empty segments, 4 segments, 64 bytes), collisions decided per folder |
| `download/internal/spool/gunzip_test.go`, `spool_test.go`, `limit_linux_test.go` and `download/internal/logsync/contract3_test.go` | Decompression rules: all gzip members decoded, broken gzip not stored and counted as an attempt, a valid gzip of empty content not stored (section 3), base-name limits, size limit on the decompressed bytes, collision with a plain file, contract 2 files neither touched nor fetched again, `.GZ` unchanged |
| `download/internal/spool/skipempty_test.go`, `download/internal/state/empty_test.go` and `download/internal/logsync/empty_test.go` | Section 3: no file of 0 bytes, plain or a valid empty gzip; the version recorded as handled |
| `download/internal/spool/pathtaken_test.go`, `download/internal/state/recorded_path_test.go`, `download/internal/logsync/path_reuse_test.go` and `contract_test.go` | Section 2.2: a recorded path is not used for other content, the same bytes may use it again, and B19 |
| `download/internal/spool/live_test.go` and `stage_test.go` | Section 7: the live path and the generation tag, `<dir>` below the log root, no overwrite, `ErrExists`, removal only below `live/`, staging with the size checks (`ErrInvalidOptions`) |
| `download/internal/live/*_test.go` | Section 7: the line rule, the prefix check, generations, sealing, a sealed file whose name is reused, expiry and removal, orphans |
| `download/internal/live/incomplete_test.go` | Section 7.2: no append after a failed or interrupted append, and the incomplete end counted when the file is removed |
| `download/internal/logsync/live_test.go` and `plan_live_test.go` | Section 7, with `cucmfake`: a continuing call log that is tail-appended, sealed and stored in full in `logs/` with identical lines; a mismatch stored in `logs/`; the four Tomcat folders; selection by `live_include` |
| `download/internal/state/live_test.go` and `live_migration_test.go` | Section 7: live entries and generations, the closed version recorded at the seal, the migrations from schema 3 and to schema 6 |
| `download/cmd/cucm-downloader/image_label_test.go` | The image label `buffer-contract="6"` |
| `data_stream/*/_dev/test/pipeline/` of the package `cucm` | The pipelines split `<dir>` from the name, read the stamp, remove it from `file.name` and build `@timestamp`, at depth 0 and with `<dir>` |
| `integration/tests/test_templates.py` in cucm-integration | The file inputs of `logs/` use path identity and close at the end of a file (sections 3 and 4, rule 3) |

## 7. Live files

### 7.1 Path

```
<data>/live/<cluster>/<node>/<service>/[<dir>/]<stem>~g<YYYYMMDDTHHMMSSZ><ext>
```

| Part | Rule |
|---|---|
| `<cluster>`, `<node>`, `<service>` | As in section 1 |
| `<dir>` | As in section 1.1: the folder of the file on the node below the log root of its service, with the same table and rules. A file outside the log root, or of a service without a row, has no `<dir>`. |
| `<stem>`, `<ext>` | The base name split at its last dot. The base name is the listed name without a final `.gzo`, else the listed name. `calllogs_00000001.txt.gzo` has the base name `calllogs_00000001.txt`, stem `calllogs_00000001`, extension `.txt`. A base name without a dot has no extension, and the tag goes at its end. A base name is at most 190 bytes. |
| `~g<YYYYMMDDTHHMMSSZ>` | The generation tag, always 18 bytes: `~g`, the UTC date and time at which the producer created this file, to the second, and `Z`. |

There is no day folder, no stamp (sections 2.1 and 2.3) and no collision suffix in `live/`.

### 7.2 Content

- The bytes are the ones CUCM delivered. The producer does not convert the charset and does not change lines. The test system showed only ASCII in call logs; their encoding for non-ASCII content is not verified. `catalina.out` is what Tomcat writes.
- A live file only grows. The producer appends whole lines only: a line ends with a line feed (byte `0x0A`), and a carriage return before it stays part of the line. Only the last append of a sealed call log can end with a line feed the producer added, when the closed file did not end with one. If an append fails or the producer stops during an append, for example with a full disk or a crash, the file can end with an incomplete line without a line feed. The producer never appends to such a file again and does not truncate it. The next refresh starts a new generation (section 7.3) that holds that line in full. The file is final, and the producer logs and counts it when it removes the file (section 7.4). An append that wrote nothing leaves the file as committed, and appending to it continues. The copy of the same call log in `logs/` keeps the bytes of the closed file, so it ends without a line feed when the closed file has none (section 7.6).
- A live file is never truncated, rewritten, renamed or replaced. If the remote file no longer continues what was taken (CUCM restarted or rewrote it), the producer starts a new file, a new generation, with a new tag.
- Live files have no file head stamp. Only a generation that starts at the start of the remote file holds its first line; for a call log that is the `FileHead` line with the UTC offset.
- The `FileHead` line of a call log has the date first and no sequence number (`YYYY/MM/DD HH:MM:SS.mmm |FileHead |UTC:+...`), so the file gets no `~h` stamp. The closed form of this line is not verified yet.

### 7.3 Generations

The generations of one remote file are the files in the same folder with the same stem and extension and different tags. The tag orders them. A new generation starts when:

- the producer sees the file for the first time (it holds the whole current content),
- the remote file was rewritten (it starts at the start of the new content, so lines can repeat what an older generation holds),
- the previous generation expired (section 7.4), so it continues where the previous one ended and repeats nothing,
- or the previous file was missing, had an unexpected size, or an append to it failed, for example after a producer crash or with a full disk, so a few lines can appear twice.

The same holds for a sealed live file (section 7.6) whose remote name is reused: when the remote content no longer continues what was taken, the producer starts a new generation at the start of the new content, as for "rewritten", and the entry is no longer sealed. If the remote content still continues it, nothing is appended and the file stays sealed.

A file that a newer generation follows gets no more bytes.

Filestream by default identifies a file by the fingerprint of its first 1024 bytes, not by its path. A new generation that starts with the same 1024 bytes as a generation still known to the reader is taken for the same file and may be skipped. This needs a rewrite of the remote file that repeats its first 1024 bytes. This is why rule 8 of section 7.7 asks for path identity.

### 7.4 Final files and removal

- A live file is final once it got no bytes for `live_max_age` (default 24 hours, configured per cluster), or earlier once it was sealed or a newer generation exists. A reader cannot always tell the earlier cases and need not.
- The producer removes a live file once it has not changed for `live_max_age`. It also removes a file below `live/` that no record of the producer names (an orphan, for example after a crash) once its modification time is older than `live_max_age`. A reader must have read a file by then. A reader outage longer than that loses the unread lines.
- A reader never deletes, renames or truncates a file in `live/`.

### 7.5 Rights

As section 3: folders `0770`, files `0640`, group 65532. A reader of `live/` needs read on files only. The buffer stays mounted read-write for `logs/`.

### 7.6 Call logs: `live/` is a preview, `logs/` is the store of record

An active call log is mirrored in `live/`. When CUCM closes it as `calllogs_<N>.txt.gz`, the producer fetches the closed file once. A test system showed this name (`calllogs_00000001.txt.gz`). The producer checks the file against the live copy and stores **these same bytes** in full in `logs/` under sections 1 to 6, as `calllogs_<N>.txt`:

- If its decoded content continues the live copy, the remaining lines are also appended to the live file, and the live file is sealed.
- If it does not continue the live copy, the live file is sealed, nothing is appended, and the producer logs and counts it.
- If no live copy exists, the file is stored like any closed file, and nothing happens in `live/`.

A closed call log is not in `logs/` only in these cases:

- CUCM deleted it before the producer could fetch it. If the producer had already sealed the live file and recorded the closed version, that version ends with the status `lost`. If it had not, nothing is recorded for the closed version, the live file stays open, and the producer tries again at the next listing while CUCM still lists the file.
- Section 1 does not store it, as for any closed file. A gzip that does not decode, or a transferred size that differs from the listed size, is a failed attempt: the status is `failed`, the producer retries, and after 10 failed attempts the status is `lost`. A decoded size above the size limit, or an invalid name, ends at once as `lost`.
- Storing failed after the seal (for example after a producer crash or with a full disk). The version stays `pending`, or becomes `failed` if the error belongs to the file, and the producer fetches the file again. If CUCM deleted the file before that second fetch, the status is `lost`. If the second fetch succeeds, fact (a) below rests on CUCM serving the same bytes again.

The producer guarantees these facts. It prescribes no `_id`.

- (a) **Lines.** A line is its bytes up to, but not including, its line feed; a carriage return before the line feed belongs to the line. A last line without a line feed ends at the end of the file. In `live/`, bytes after the last line feed are not a line (section 7.7, rule 4). For a closed call log that continued its live copy, every line in its `live/` generations equals, byte for byte, the line at the same position of the content in `logs/`. Both copies are unconverted (sections 1 and 7.2).
- (b) **Names.** The `live/` base name (the name without `~g<tag>`, rule 3 of section 7.7) equals the `logs/` base name: the stored name without its stamp, if any, and without its collision suffix. Both copies also have the same `<dir>` (section 1.1). In practice a call log gets no stamp, because its first line is neither a file head of section 2.1 nor an audit header.
- (c) **Repeats.** Every line in `live/` of such a call log is also in `logs/`. A reader that reads both areas must remove the repeats across them. For a call log that did not continue its live copy, lines in `live/` may or may not appear in `logs/`.

A closed call log can end without a final line feed. The producer stores its bytes as they are and adds nothing in `logs/`, while in `live/` every line ends with a line feed (section 7.2). A line-based reader may not read a last line without a line feed. On a test system the closed call log ended with a line feed; this is not guaranteed for every version. The producer logs and counts every closed call log of a live copy that ends without one.

**Switch-off rule.** Live mode is off for a service when its `live_include` pattern is removed. Nothing more is then appended. Existing live files become final; they are not sealed, and the producer removes them after `live_max_age`. Closed call logs are stored in `logs/` as always. Turning live mode on again starts a new generation with the whole content.

### 7.7 Rules for readers

1. Read `live/` with an input that never deletes: no `delete` option on that input.
2. Split the path below `live/`: three segments `<cluster>/<node>/<service>`, then zero to four `<dir>` segments, then the name. There is no day folder. Do not assume a fixed depth.
3. Take the generation tag from the last `~g` in the name that is followed by `YYYYMMDDTHHMMSSZ` (8 digits, `T`, 6 digits, `Z`). Remove it to get the base name, the CUCM name without `.gzo`.
4. The stored path is the identity of a live file. A file only grows, so it is safe to read up to the last line feed at any time. Bytes after the last line feed are not a line: they can be the incomplete end of an abandoned generation (section 7.2), whose line a newer generation holds in full. A reader must not emit them.
5. The bytes are unconverted. The encoding of call logs is not verified yet; cp1252 is a candidate. It is to be checked on a call with a non-ASCII name. Whatever holds applies equally to the copies in `live/` and in `logs/`.
6. Several generations of one remote file can exist, so do not deduplicate by name. Within `live/`, lines repeat only in three cases: after a rewrite of the remote file, after a producer crash or a failed append between an append and its commit, or when live mode is turned on again (section 7.6). Across the areas, every line of a closed call log that continued its live copy is in both `live/` and `logs/` (section 7.6). Every call-log and Tomcat line carries a timestamp to the millisecond, so byte-identical distinct lines are rare but possible. A reader that builds a deterministic `_id` from the cluster, the node, the base name (section 7.6 b) and the line bytes removes the repeats and, rarely, a genuine identical line.
7. Close a file on inactivity, for example `close.on_state_change.inactive: 5m`, and keep `clean_removed` on. The producer removes a live file once it has not changed for `live_max_age` (default 24 hours).
8. Use path identity (`file_identity.path`) or native (inode) identity, not fingerprint. Every generation has a unique name that is never reused (`O_EXCL`), a file only grows and is never renamed, so the path identifies it safely. Fingerprint identity can skip a new generation whose first 1024 bytes equal those of an older one.
9. Times in call-log lines and in `catalina.out` carry no UTC offset, and a generation may lack the `FileHead` line. Take the offset from the policy.
10. For call logs, read both areas:
    - `live/<cluster>/<node>/CiscoCallManager/calllogs_*~g*.txt`, without delete (a preview);
    - `logs/<cluster>/<node>/CiscoCallManager/<day>/calllogs_*.txt`, with delete (the store of record).

    A reader that reads both must remove the lines that repeat across them (section 7.6). A reader that reads only `logs/` gets every closed call log in full and nothing of the active one.
11. For Tomcat read `live/<cluster>/<node>/CiscoTomcat/catalina~g*.out` and `live/<cluster>/<node>/CiscoTomcat/<dir>/catalina~g*.out` (no delete) beside the dated files in `logs/`.

### 7.8 Examples

Values are synthetic. The call-log folder on the node is shown as an example; it is taken to lie outside the CallManager log root, so there is no `<dir>`.

| ID | Path below `<data>/` | Meaning |
|---|---|---|
| L1 | `live/lab/cucm1/CiscoCallManager/calllogs_00000001~g20261120T101500Z.txt` | First generation of the active `calllogs_00000001.txt.gzo`, created 2026-11-20 10:15:00 UTC; holds the whole content at that time, starting with the `FileHead` line |
| L2 | `live/lab/cucm1/CiscoCallManager/calllogs_00000001~g20261120T113200Z.txt` | Later generation of the same file after L1 expired: only lines appended after L1's last line, no `FileHead` |
| L3 | `live/lab/cucm1/CiscoTomcat/catalina~g20261120T020512Z.out` | `/var/log/active/tomcat/logs/catalina.out`, directly in the log root |
| L4 | `live/lab/cucm1/CiscoTomcat/axl-tomcat/catalina~g20261120T020512Z.out` | `/var/log/active/tomcat/logs/axl-tomcat/catalina.out`, `<dir>` is `axl-tomcat`; does not collide with L3 |
| L5 | `live/lab/cucm1/CiscoTomcat/catalina~g20261121T020433Z.out` | New generation of L3 after CUCM rewrote `catalina.out` at 02:00: starts at the start of the new content |
| L6 | `logs/lab/cucm1/CiscoCallManager/2026-11-21/calllogs_00000002.txt` | A closed call log that was never mirrored in `live/`, stored by contract 3 |
| L7 | `live/lab/cucm1/CiscoTomcat/console~g20261120T020512Z` | A base name without a dot: the tag goes at the end (example name) |
| L8 | `logs/lab/cucm1/CiscoCallManager/2026-11-21/calllogs_00000001.txt` | The closed form of L1 and L2, stored in full, although its last lines were also appended to L2 |

### 7.9 Recommended inputs (informative)

This example is unverified until tested.

```yaml
- type: filestream
  id: cucm-calllog-live
  paths:
    - /data/live/*/*/CiscoCallManager/calllogs_*~g*.txt
  # encoding: to be verified, see rule 5
  file_identity.path: ~
  close.on_state_change.inactive: 5m
  clean_removed: true
```

The `apache_tomcat` policy adds `/data/live/*/*/CiscoTomcat/catalina~g*.out` and `/data/live/*/*/CiscoTomcat/*/catalina~g*.out` to its `catalina` stream, without `delete`. The inputs belong to the package `cucm`.

The tests that check section 7 are listed in section 6.
