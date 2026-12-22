#!/bin/sh
# Install the pinned gitleaks release binary, used by the CI workflows.
#
#   install-gitleaks.sh <dir>   download gitleaks <GITLEAKS_VERSION> for linux x64 from github.com, check the
#                               SHA-256 of the archive against GITLEAKS_SHA256 before it is unpacked, and
#                               install the binary as <dir>/gitleaks; prints "gitleaks <version> installed in
#                               <dir>" and exits 0; exit 1 when curl, sha256sum or tar is missing, <dir> is not
#                               an existing writable directory, the download fails, the hash differs, the
#                               archive has no regular file gitleaks or the binary reports another version
#                               (nothing is installed then); exit 2 on a wrong number of arguments or an
#                               argument that is empty or starts with -
#
# This is the only place that pins the version and the hash. To update them, follow AD235.
set -eu

GITLEAKS_VERSION=8.30.0
# From gitleaks_8.30.0_checksums.txt of the release v8.30.0 on github.com, line gitleaks_8.30.0_linux_x64.tar.gz,
# checked on 2026-12-20: the same value as sha256sum of the downloaded archive.
GITLEAKS_SHA256='79a3ab579b53f71efd634f3aaf7e04a0fa0cf206b7ed434638d1547a2470a66e'
GITLEAKS_URL="https://github.com/gitleaks/gitleaks/releases/download/v${GITLEAKS_VERSION}/gitleaks_${GITLEAKS_VERSION}_linux_x64.tar.gz"
# Seconds for the whole download, and the number of retries after a failed attempt.
DOWNLOAD_TIMEOUT=120
DOWNLOAD_RETRIES=3

die() { echo "$*" >&2; exit 1; }
usage() { echo "usage: install-gitleaks.sh <dir>" >&2; exit 2; }

[ $# -eq 1 ] || usage
case $1 in
'' | -*) usage ;;
esac
dir=$1

[ -d "$dir" ] && [ -w "$dir" ] || die "$dir is not an existing writable directory"
for tool in curl sha256sum tar; do
	command -v "$tool" >/dev/null 2>&1 || die "$tool not found"
done

work=$(mktemp -d) || die "cannot create a temporary directory"
staged=$dir/.gitleaks.$$
# dash and ash skip the EXIT trap on a signal, so the signals turn into an exit.
trap 'rm -rf "$work"; rm -f "$staged"' EXIT
trap 'exit 1' HUP INT TERM
archive=$work/archive.tar.gz

curl -sS -f -L --proto '=https' --retry "$DOWNLOAD_RETRIES" -m "$DOWNLOAD_TIMEOUT" -o "$archive" "$GITLEAKS_URL" ||
	die "download of $GITLEAKS_URL failed"

# A separate command: a pipeline would hide a failing sha256sum.
sum_line=$(sha256sum "$archive") || die "cannot compute the checksum of $archive"
actual=${sum_line%% *}
[ -n "$actual" ] && [ "$actual" = "$GITLEAKS_SHA256" ] ||
	die "checksum mismatch for $archive: expected $GITLEAKS_SHA256, got $actual"

mkdir "$work/x"
tar -xzf "$archive" -C "$work/x" gitleaks || die "cannot unpack gitleaks from the archive"
# A symbolic link as the member is refused, even when it points to a file.
[ -f "$work/x/gitleaks" ] && [ ! -L "$work/x/gitleaks" ] || die "the archive member gitleaks is not a regular file"

# "gitleaks version" prints the bare version and a line feed (checked with 8.30.0).
reported=$("$work/x/gitleaks" version) || die "the downloaded gitleaks does not run"
[ "$reported" = "$GITLEAKS_VERSION" ] || die "the downloaded gitleaks reports version $reported, expected $GITLEAKS_VERSION"

# Staged next to the target and moved in one step, so a failed copy or chmod leaves no partial binary. mv into an
# existing directory would move the file inside it, so that case is refused first.
[ ! -d "$dir/gitleaks" ] || die "$dir/gitleaks is a directory"
cp "$work/x/gitleaks" "$staged" || die "cannot copy gitleaks to $dir"
chmod 755 "$staged" || die "cannot set the mode of $staged"
mv "$staged" "$dir/gitleaks" || die "cannot install gitleaks as $dir/gitleaks"
echo "gitleaks $GITLEAKS_VERSION installed in $dir"
