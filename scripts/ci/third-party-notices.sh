#!/bin/sh
# Writes or checks download/THIRD_PARTY_NOTICES.txt: the licence texts of every Go module linked
# into the release binary (linux/amd64, CGO off, as the Dockerfile builds it) and of the Go
# toolchain itself. The file is checked in and copied into the image, so the output must not
# depend on time, locale or the machine.
#
# Usage, from the repository root, with Go on the PATH (CI: golang:1.26.12-alpine):
#   sh scripts/ci/third-party-notices.sh           write the file
#   sh scripts/ci/third-party-notices.sh --check   exit 0 if the file is current, else 1
# Any other argument: usage message, exit 2. A linked module without a licence file: exit 1.
set -eu
export LC_ALL=C

NOTICES_FILE=download/THIRD_PARTY_NOTICES.txt
MAIN_PACKAGE=./cmd/cucm-downloader
REGENERATE_COMMAND="sh scripts/ci/third-party-notices.sh"
# Separator line above each heading in the notices file.
RULE="================================================================================"

work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT

usage() {
	echo "usage: sh scripts/ci/third-party-notices.sh [--check]" >&2
	exit 2
}

# Prints one file with CRLF line endings turned into LF, under a heading, and a closing newline
# so that a file without a final newline cannot run into the next heading.
emit_file() {
	printf '%s\n' "--- $1 ---"
	sed 's/\r$//' "$2"
	printf '\n'
}

# Prints the licence files of directory $1 for the module named $2. Fails if it has none of
# the LICENSE/LICENCE/COPYING kind.
emit_module_files() {
	module_dir=$1
	module_name=$2
	found_licence=no
	# The pattern list is quoted, so no pattern is globbed against the current directory. $pattern is
	# deliberately unquoted after "$module_dir"/ so that it is globbed only inside the module directory.
	# LICENSE*, LICENCE* and COPYING* count as the licence; the others are copied when present.
	for pattern in 'LICENSE*' 'LICENCE*' 'COPYING*' 'NOTICE*' 'PATENTS*' 'AUTHORS*'; do
		for file in "$module_dir"/$pattern; do
			[ -f "$file" ] || continue
			emit_file "$(basename "$file")" "$file"
			case $pattern in
			LICENSE* | LICENCE* | COPYING*) found_licence=yes ;;
			esac
		done
	done
	if [ "$found_licence" = no ]; then
		echo "error: module $module_name has no LICENSE, LICENCE or COPYING file in $module_dir" >&2
		exit 1
	fi
}

# Lists "path|version|dir" of every non-main module linked into the release binary, sorted by path.
list_modules() {
	go -C download mod download
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go -C download list -deps \
		-f '{{with .Module}}{{if not .Main}}{{.Path}}|{{.Version}}|{{.Dir}}{{end}}{{end}}' \
		"$MAIN_PACKAGE" >"$work_dir/modules.raw"
	grep -v '^$' "$work_dir/modules.raw" | sort -u >"$work_dir/modules.txt"
}

emit_notices() {
	list_modules
	printf '%s\n\n' "Third-party software in the cucm-downloader image; cucm-downloader itself is licensed under Apache-2.0 (LICENSE in the source repository)."

	goroot=$(go env GOROOT)
	printf '%s\nGo toolchain and standard library %s\n%s\n' "$RULE" "$(go env GOVERSION)" "$RULE"
	for file in LICENSE PATENTS; do
		emit_file "$file" "$goroot/$file"
	done

	while IFS='|' read -r path version dir; do
		printf '%s\nModule %s %s\n%s\n' "$RULE" "$path" "$version" "$RULE"
		emit_module_files "$dir" "$path"
	done <"$work_dir/modules.txt"
}

check_only=no
case $# in
0) ;;
1)
	[ "$1" = "--check" ] || usage
	check_only=yes
	;;
*) usage ;;
esac

[ -f download/go.mod ] || {
	echo "error: run from the repository root (download/go.mod not found)" >&2
	exit 2
}

emit_notices >"$work_dir/notices.txt"

if [ "$check_only" = no ]; then
	cp "$work_dir/notices.txt" "$NOTICES_FILE"
	echo "wrote $NOTICES_FILE"
	exit 0
fi

if [ -f "$NOTICES_FILE" ] && cmp -s "$work_dir/notices.txt" "$NOTICES_FILE"; then
	echo "$NOTICES_FILE is current"
	exit 0
fi
echo "error: $NOTICES_FILE is out of date. Regenerate it with: $REGENERATE_COMMAND" >&2
exit 1
