#!/bin/sh
# Scan a local image for known vulnerabilities with a pinned Trivy, used by the branch and release workflows.
# Reads only its argument and the allowlist .trivyignore.yaml in the repository root.
#
#   scan-image.sh <image-ref>   print a table of all findings, then fail (exit 1) on a fixable HIGH or
#                               CRITICAL finding that the allowlist does not accept; exit 2 on a missing argument
#
# Trivy runs in a container without a bind mount and without the Docker socket: the image and the
# allowlist are copied in with docker cp. The only network access is the vulnerability database download,
# cached in the Docker volume trivy-cache.
set -eu

# Pinned by digest of the multi-arch index, never by tag only. 0.77.0, published 2026-12-01; digest read
# from the Docker Hub tag list and confirmed by pulling it by digest.
TRIVY_IMAGE='aquasec/trivy:0.77.0@sha256:6c905f47039ccead7e05e9c452b9a880e02d5a410d7eb6b70fa71fd9f7f54a36'
CACHE_VOLUME=trivy-cache
GATE_SEVERITIES=HIGH,CRITICAL

die() { echo "$*" >&2; exit 1; }

[ $# -eq 1 ] && [ -n "$1" ] || { echo "usage: scan-image.sh <image-ref>" >&2; exit 2; }
image=$1

allowlist=$(dirname "$0")/../../.trivyignore.yaml
[ -f "$allowlist" ] || die "allowlist $allowlist not found"

common='--scanners vuln --input /tmp/image.tar --no-progress --disable-telemetry --skip-version-check'
# Run 1 shows everything, including findings without a fix, and never fails on findings. Run 2 reuses the
# database of run 1 and decides the exit code.
script="set -e
trivy image $common --format table
trivy image $common --skip-db-update --skip-java-db-update --severity $GATE_SEVERITIES --ignore-unfixed --ignorefile /tmp/.trivyignore.yaml --exit-code 1 --format table"

workdir=$(mktemp -d)
container=
cleanup() {
	[ -z "$container" ] || docker rm -f "$container" >/dev/null 2>&1 || true
	rm -rf "$workdir"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

docker save "$image" -o "$workdir/image.tar" || die "cannot save image $image"
container=$(docker create -v "$CACHE_VOLUME:/root/.cache/trivy" --entrypoint sh "$TRIVY_IMAGE" -c "$script") ||
	die "cannot create the scanner container"
docker cp "$workdir/image.tar" "$container:/tmp/image.tar" || die "cannot copy the image into the scanner"
docker cp "$allowlist" "$container:/tmp/.trivyignore.yaml" || die "cannot copy the allowlist into the scanner"

# docker start -a returns the exit code of the container's process. It runs in the background and is
# waited for, because a shell runs a trap only after a foreground command ends: this way a signal
# reaches the trap at once. An interrupted wait returns more than 128; the trap then removes the container.
status=0
docker start -a "$container" &
wait $! || status=$?
exit "$status"
