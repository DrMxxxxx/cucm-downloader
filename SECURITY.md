# Security policy

The CUCM Downloader is a spare-time project maintained by one person. This page says how to report a vulnerability and how to run the Downloader safely.

## Supported versions

Only the latest release receives security fixes. The project is before version 1.0, and fixes are not backported to older releases. The release list is in [`CHANGELOG.md`](CHANGELOG.md). If you can, update to the latest release before you report a problem, so that the report describes current code.

## Reporting a vulnerability

Report a vulnerability privately through GitHub's private vulnerability reporting. Either:

- open https://github.com/DrMxxxxx/cucm-downloader/security/advisories/new, or
- open the **Security** tab of the repository and choose **Report a vulnerability**.

Do not report a vulnerability in a public issue, pull request or discussion. Do not send it by e-mail. The report stays private until a fixed release is published.

### What to include

- The Downloader version: the image tag, or the label `org.opencontainers.image.version`. The labels are described in [Image labels](download/README.md#image-labels).
- The CUCM version, if it matters for the problem.
- The component and the steps that trigger the problem.
- The expected impact.
- A minimal excerpt of the configuration, if it is needed.

Mask host names, user names and IP addresses, for example with `example.test` and the documentation address ranges `192.0.2.0/24`, `198.51.100.0/24` and `203.0.113.0/24`.

Never send passwords, certificates with private keys, real log files, SDL traces (the trace files that hold call data) or incident captures (the copies of one time window made by the `capture` command). They can hold credentials and personal data. If one log line matters, send only that line, masked. The state database holds host names and file paths, so if you send it, mask them first.

## What to expect

- No response time is guaranteed. The maintainer answers in the advisory when the report has been read, and a reply can take a while.
- Where a fix is needed, it is prepared in a private fork of the advisory.
- The fixed release and the published advisory appear together. No details are published before the fixed release.
- If you plan to publish your findings, agree on a disclosure date with the maintainer first.
- The advisory names you as the reporter, unless you decline.

## Scope

In scope:

- the Go code in `download/`,
- the image: `download/Dockerfile` and the image it builds,
- the published files in `deploy/`: `compose.yaml`, `compose.secrets.example.yaml` and `config.example.yaml`,
- the scripts in `scripts/ci/` and the hooks in `.githooks/`.

Out of scope:

- Cisco Unified Communications Manager (CUCM) itself. Report a problem in CUCM to Cisco.
- The Elastic Agent and the Elastic integration `cucm`.
- The host, its operating system and the Docker setup of the operator.

Upstream projects: a vulnerability in a Go module or in the distroless base image belongs to the upstream project. Tell the maintainer if the Downloader is affected and the latest release does not yet include the fix. A finding of the vulnerability scan that has no known way to exploit it may be reported as a normal public issue. The scan is described in [Vulnerability scan](download/README.md#vulnerability-scan).

## Running the Downloader safely

1. Keep credentials only in secret files. Each file needs mode `0400` and the owner UID 65532 (the user ID the container runs as). Compose mounts them as secrets. See [Connect a cluster](README.md#connect-a-cluster). The configuration rejects a `password` key.
2. Never commit secret files or a real configuration file. `deploy/secrets/` and `deploy/config.yaml` are listed in `.gitignore`. In a clone or fork, turn on the secret scan hook with `git config core.hooksPath .githooks`. See [Secret scan before each commit](download/README.md#secret-scan-before-each-commit).
3. Use a dedicated application user that has only the two roles described in [The CUCM account](README.md#the-cucm-account). Standard SERVICEABILITY can also change serviceability settings. Protect the password like an administrator password, and change it when someone who knew it leaves.
4. Keep TLS verification on. Set `insecure_skip_verify: false` outside test systems. Without verification, your credentials can reach an impostor. See [TLS verification](download/README.md#tls-verification).
5. Restrict access to the buffer and the archive. They can hold personal data, such as phone numbers, SIP URIs (the addresses of SIP endpoints) and IP addresses. The Elastic Agent must never read the archive. See [Data protection](download/README.md#data-protection).
6. Keep the Compose hardening: the container runs as UID 65532, with a read-only root file system, `cap_drop: [ALL]`, `no-new-privileges:true` and no published port. See [Quick start with the published image](README.md#quick-start-with-the-published-image).
