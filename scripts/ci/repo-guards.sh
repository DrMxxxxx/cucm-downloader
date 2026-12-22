#!/bin/sh
# Repository rules: forbidden file types, a 1 MiB size limit and private data. Run from the repository root.
# Prints only file names, never file content.
set -eu

max_bytes=1048576
failed=0

tracked=$(mktemp)
trap 'rm -f "$tracked"' EXIT
git ls-files >"$tracked"

forbidden=$(grep -E '\.(p12|pfx|key|log|gz|gzo)$' "$tracked" || true)
if [ -n "$forbidden" ]; then
	echo "file types not allowed in the repository:"
	echo "$forbidden"
	failed=1
fi

while IFS= read -r file; do
	[ -f "$file" ] || continue
	size=$(wc -c <"$file")
	if [ "$size" -gt "$max_bytes" ]; then
		echo "file over 1 MiB: $file ($size bytes)"
		failed=1
	fi
done <"$tracked"

# Private data must not be tracked: RFC 1918 addresses (10/8, 172.16/12, 192.168/16) are flagged
# anywhere, as are URLs to such hosts and local user paths (Windows with either slash, /c/Users,
# /Users and /home). Tests and docs use the RFC 5737 ranges instead (192.0.2.0/24,
# 198.51.100.0/24, 203.0.113.0/24).
# git grep prints file names only (-l); exit status above 1 means the scan itself failed.
private_pattern='(^|[^0-9.])(10\.[0-9]{1,3}|172\.(1[6-9]|2[0-9]|3[01]))\.[0-9]{1,3}\.[0-9]{1,3}([^0-9]|$)|(^|[^0-9.])192\.168\.[0-9]|https?://(10\.|172\.(1[6-9]|2[0-9]|3[01])\.)|[A-Za-z]:[\/]+Users[\/]|(^|[^A-Za-z0-9._-])/(Users|home)/[A-Za-z]|/[cC]/Users/[A-Za-z]'
status=0
private=$(git grep -lIE -e "$private_pattern") || status=$?
if [ "$status" -gt 1 ]; then
	echo "private data scan failed"
	failed=1
elif [ "$status" -eq 0 ]; then
	echo "private data found in:"
	echo "$private"
	failed=1
fi

# The tests run with checkptr off for modernc.org/... only (see the CI test step). That is safe
# to say only while our own module imports no unsafe, so no tracked Go file under download/ may
# import it: plain, in an import block, with a name or blank. The pattern wants the import path
# alone on its line, so comments and strings that only mention unsafe do not match.
unsafe_pattern='^[[:space:]]*(import[[:space:]]*\(?[[:space:]]*|import[[:space:]]+)?(([A-Za-z_][A-Za-z0-9_]*|\.)[[:space:]]+)?"unsafe"[[:space:]]*\)?[[:space:]]*(//.*|/\*.*\*/[[:space:]]*)?$'
status=0
unsafe_files=$(git grep -lE -e "$unsafe_pattern" -- 'download/*.go') || status=$?
if [ "$status" -gt 1 ]; then
	echo "unsafe import scan failed"
	failed=1
elif [ "$status" -eq 0 ]; then
	echo "unsafe must not be imported (checkptr is off for modernc.org/... in the tests), found in:"
	echo "$unsafe_files"
	failed=1
fi

if [ "$failed" -ne 0 ]; then
	exit 1
fi
echo "repository guards passed"
