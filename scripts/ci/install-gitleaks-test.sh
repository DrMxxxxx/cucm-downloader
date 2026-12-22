#!/bin/sh
# Tests for install-gitleaks.sh. Every test runs a copy of the script in a temporary directory that this
# script creates and removes. The copy carries the SHA-256 of a fixture archive that this script builds
# with tar. No network: a curl stub on PATH copies the fixture to the -o path, or fails on request, and
# logs its arguments. A tar stub logs its call and runs the real tar. The script under test runs with a
# PATH that holds only symbolic links to the tools it needs and these stubs.
#
#   sh scripts/ci/install-gitleaks-test.sh
#
# Needs sh, tar, gzip, sha256sum, mktemp, cp, mv, rm, mkdir, chmod, ln, ls, cat, cmp, sed, grep, head, cut, tr and
# wc. Prints "ok <name>" or "FAIL <name>: <reason> (catches: <defect>)" per test, then the counts. Exit
# status: 0 if every test passed, 1 otherwise.
set -u

case $0 in
*/*) here=${0%/*} ;;
*) here=. ;;
esac
here=$(cd "$here" && pwd)
script=$here/install-gitleaks.sh
precommit=$here/../../.githooks/pre-commit
if [ ! -f "$script" ]; then
	echo "install-gitleaks.sh not found next to $0" >&2
	exit 1
fi

orig_path=$PATH
sh_bin=$(command -v sh) || {
	echo "sh not found" >&2
	exit 1
}
REAL_TAR=$(command -v tar) || {
	echo "tar is needed to run these tests" >&2
	exit 1
}
export REAL_TAR

base=$(mktemp -d "${TMPDIR:-/tmp}/install-gitleaks-test.XXXXXX") || exit 1
cleanup() {
	status=$?
	[ -n "$base" ] && rm -rf "$base"
	exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

LC_ALL=C
export LC_ALL

# The tools the script under test and the stubs use, linked into the PATH of the script.
linked_tools='mktemp rm mkdir cp chmod mv sha256sum gzip gunzip'
real_dir=$base/real
mkdir -p "$real_dir"
for tool in $linked_tools; do
	found=$(command -v "$tool") || found=
	case $tool in
	gunzip) ;; # optional: GNU tar calls gzip, busybox tar has its own
	*)
		if [ -z "$found" ]; then
			echo "$tool is needed to run these tests" >&2
			exit 1
		fi
		;;
	esac
	[ -z "$found" ] || ln -s "$found" "$real_dir/$tool"
done

# --- constants worked out from the task -----------------------------------------------------------
version=$(sed -n "s/^GITLEAKS_VERSION=//p" "$script")
url="https://github.com/gitleaks/gitleaks/releases/download/v${version}/gitleaks_${version}_linux_x64.tar.gz"
usage_text='usage: install-gitleaks.sh <dir>'
orig_hash_lines=$(grep -c '^GITLEAKS_SHA256=' "$script")
orig_hash_valid=$(grep -Ec "^GITLEAKS_SHA256='[0-9a-f]{64}'\$" "$script")
wrong_hash=0000000000000000000000000000000000000000000000000000000000000000

# --- fixtures ----------------------------------------------------------------------------------------
fx=$base/fx
mkdir -p "$fx/good" "$fx/wrongver" "$fx/nomember" "$fx/symlink"
# mode 700, so that a test of mode 755 shows the script sets it.
printf '#!/bin/sh\necho %s\n' "$version" >"$fx/good/gitleaks"
chmod 700 "$fx/good/gitleaks"
printf '#!/bin/sh\necho 0.0.1\n' >"$fx/wrongver/gitleaks"
chmod 700 "$fx/wrongver/gitleaks"
echo 'not the binary' >"$fx/nomember/README"
# A link to a file that runs and prints the right version: only the link check can refuse it.
ln -s "$fx/good/gitleaks" "$fx/symlink/gitleaks"
tar -czf "$fx/good.tgz" -C "$fx/good" gitleaks || exit 1
tar -czf "$fx/wrongver.tgz" -C "$fx/wrongver" gitleaks || exit 1
tar -czf "$fx/nomember.tgz" -C "$fx/nomember" README || exit 1
tar -czf "$fx/symlink.tgz" -C "$fx/symlink" gitleaks || exit 1
good_hash=$(sha256sum "$fx/good.tgz")
good_hash=${good_hash%% *}

# --- stubs -------------------------------------------------------------------------------------------
stubs=$base/stubs
mkdir -p "$stubs"
# curl: logs its arguments, then fails (CURL_FAIL=1), signals its parent (CURL_TERM=1) or copies
# $CURL_FIXTURE to the -o path.
cat >"$stubs/curl" <<'STUB'
#!/bin/sh
echo "$*" >>"$CASE_DIR/curl.log"
[ "${CURL_FAIL:-}" != 1 ] || exit 22
out=
while [ $# -gt 0 ]; do
	[ "$1" != -o ] || out=$2
	shift
done
echo "$out" >"$CASE_DIR/curl.out"
if [ "${CURL_TERM:-}" = 1 ]; then
	kill -TERM "$PPID"
	exit 0
fi
cp "$CURL_FIXTURE" "$out"
STUB
cat >"$stubs/tar" <<'STUB'
#!/bin/sh
echo "$*" >>"$CASE_DIR/tar.log"
exec "$REAL_TAR" "$@"
STUB
printf '#!/bin/sh\nexit 1\n' >"$stubs/failing"
chmod +x "$stubs/curl" "$stubs/tar" "$stubs/failing"

total=0
passed=0
failed=0
case_n=0
reason=

fail() {
	reason="$reason [$*]"
}

assert_eq() {
	[ "$2" = "$3" ] || fail "$1: expected <$2> got <$3>"
}

# T <name> <defect it catches> <function> [args]: runs one test in a fresh directory.
T() {
	t_name=$1
	t_defect=$2
	shift 2
	total=$((total + 1))
	case_n=$((case_n + 1))
	cdir=$base/c$case_n
	dir=$cdir/dir
	tmp=$cdir/tmp
	bin=$cdir/bin
	mkdir -p "$dir" "$tmp" "$bin"
	PATH=$orig_path
	export PATH
	unset CURL_FAIL CURL_TERM CURL_FIXTURE
	CASE_DIR=$cdir
	export CASE_DIR
	reason=
	"$@"
	if [ -z "$reason" ]; then
		passed=$((passed + 1))
		echo "ok $t_name"
	else
		failed=$((failed + 1))
		echo "FAIL $t_name:$reason (catches: $t_defect)"
	fi
}

# --- helpers -----------------------------------------------------------------------------------------
# setup <archive name> [hash]: the PATH of the script, the fixture for curl and the copy of the script that
# pins <hash> (default: the hash of the archive).
setup() {
	for tool in "$real_dir"/*; do
		ln -s "$tool" "$bin/${tool##*/}"
	done
	cp "$stubs/curl" "$stubs/tar" "$bin/"
	CURL_FIXTURE=$fx/$1.tgz
	export CURL_FIXTURE
	if [ $# -ge 2 ]; then
		pinned=$2
	else
		pinned=$(sha256sum "$CURL_FIXTURE")
		pinned=${pinned%% *}
	fi
	copy=$cdir/install-gitleaks.sh
	sed "s/^GITLEAKS_SHA256=.*/GITLEAKS_SHA256='$pinned'/" "$script" >"$copy"
	if [ "$(grep -c "^GITLEAKS_SHA256='$pinned'\$" "$copy")" != 1 ]; then
		fail "the hash line of the copy was not replaced"
	fi
}

# without <tool>: takes a tool out of the PATH of the script.
without() { rm -f "$bin/$1"; }
# failing <tool>: the tool exits 1 without doing anything.
failing() {
	rm -f "$bin/$1"
	cp "$stubs/failing" "$bin/$1"
}

# run_inst <arguments>: runs the copy with the restricted PATH and TMPDIR in the case directory.
run_inst() {
	(cd "$cdir" && PATH=$bin TMPDIR=$tmp "$sh_bin" "$copy" "$@") </dev/null >"$cdir/out" 2>"$cdir/err"
	rc=$?
}

assert_rc() { assert_eq "exit status" "$1" "$rc"; }
assert_out() { assert_eq stdout "$1" "$(cat "$cdir/out")"; }
assert_err() { assert_eq stderr "$1" "$(cat "$cdir/err")"; }
assert_no_out() { assert_eq "stdout" "" "$(cat "$cdir/out")"; }
assert_dir_empty() { assert_eq "content of the install directory" "" "$(ls -A "$dir")"; }
assert_tmp_empty() { assert_eq "content of TMPDIR" "" "$(ls -A "$tmp")"; }
assert_curl_calls() { assert_eq "number of curl calls" "$1" "$(if [ -f "$cdir/curl.log" ]; then wc -l <"$cdir/curl.log" | tr -d ' '; else echo 0; fi)"; }
assert_no_tar() { [ ! -e "$cdir/tar.log" ] || fail "tar was called: $(cat "$cdir/tar.log")"; }
# mode_of <file>: the first ten characters of ls -l, for example -rwxr-xr-x.
mode_of() { ls -ld "$1" | head -n 1 | cut -c1-10; }

# --- tests -------------------------------------------------------------------------------------------
t_hash_line_is_unique() {
	assert_eq "lines starting with GITLEAKS_SHA256=" 1 "$orig_hash_lines"
	assert_eq "such lines with 64 lowercase hex characters in single quotes" 1 "$orig_hash_valid"
}

t_version_matches_precommit() {
	if [ ! -f "$precommit" ]; then
		fail "$precommit not found"
		return
	fi
	tag=$(sed -n "s/^image='[^:']*:v\\([^@']*\\)[@'].*/\\1/p" "$precommit")
	assert_eq "image tag in .githooks/pre-commit" "$version" "$tag"
	[ -n "$version" ] || fail "no GITLEAKS_VERSION found in the script"
}

t_success_installs_binary() {
	setup good
	run_inst "$dir"
	assert_rc 0
	assert_out "gitleaks $version installed in $dir"
	assert_err ""
	assert_eq "content of the install directory" gitleaks "$(ls -A "$dir")"
	cmp -s "$fx/good/gitleaks" "$dir/gitleaks" || fail "the installed file differs from the archive member"
	assert_eq "mode" -rwxr-xr-x "$(mode_of "$dir/gitleaks")"
	assert_curl_calls 1
}

t_curl_arguments() {
	setup good
	run_inst "$dir"
	args=$(cat "$cdir/curl.log")
	case " $args " in
	*" -f "*) ;;
	*) fail "no -f in <$args>" ;;
	esac
	case " $args " in
	*" --proto =https "*) ;;
	*) fail "no --proto =https in <$args>" ;;
	esac
	case "$args" in
	*" $url") ;;
	*) fail "the URL is not the last argument: <$args>" ;;
	esac
	assert_eq "number of https URLs" 1 "$(echo "$args" | tr ' ' '\n' | grep -c '^https://')"
}

t_hash_mismatch_fails_before_unpacking() {
	setup good "$wrong_hash"
	run_inst "$dir"
	assert_rc 1
	assert_no_out
	assert_no_tar
	assert_dir_empty
	case $(cat "$cdir/err") in
	"checksum mismatch for "*": expected $wrong_hash, got $good_hash") ;;
	*) fail "stderr: <$(cat "$cdir/err")>" ;;
	esac
}

t_curl_failure_installs_nothing() {
	setup good
	CURL_FAIL=1
	export CURL_FAIL
	run_inst "$dir"
	assert_rc 1
	assert_no_out
	assert_err "download of $url failed"
	assert_no_tar
	assert_dir_empty
	assert_tmp_empty
}

t_missing_tool() {
	setup good
	without "$1"
	run_inst "$dir"
	assert_rc 1
	assert_no_out
	assert_err "$1 not found"
	assert_curl_calls 0
	assert_no_tar
	assert_dir_empty
	assert_tmp_empty
}

t_wrong_version_installs_nothing() {
	setup wrongver
	run_inst "$dir"
	assert_rc 1
	assert_no_out
	assert_err "the downloaded gitleaks reports version 0.0.1, expected $version"
	assert_dir_empty
	assert_tmp_empty
}

t_archive_without_member_fails() {
	setup nomember
	run_inst "$dir"
	assert_rc 1
	assert_no_out
	[ -n "$(cat "$cdir/err")" ] || fail "empty stderr"
	assert_dir_empty
	assert_tmp_empty
}

t_symlink_member_fails() {
	setup symlink
	run_inst "$dir"
	assert_rc 1
	assert_no_out
	assert_err "the archive member gitleaks is not a regular file"
	assert_dir_empty
	assert_tmp_empty
}

t_usage() {
	setup good
	run_inst "$@"
	assert_rc 2
	assert_no_out
	assert_err "$usage_text"
	assert_curl_calls 0
}

t_missing_dir_fails() {
	setup good
	run_inst "$cdir/nosuchdir"
	assert_rc 1
	assert_no_out
	assert_err "$cdir/nosuchdir is not an existing writable directory"
	assert_curl_calls 0
	[ ! -e "$cdir/nosuchdir" ] || fail "the directory was created"
}

t_file_as_dir_fails() {
	setup good
	: >"$cdir/afile"
	run_inst "$cdir/afile"
	assert_rc 1
	assert_err "$cdir/afile is not an existing writable directory"
	assert_curl_calls 0
}

t_workdir_removed_after_success() {
	setup good
	run_inst "$dir"
	assert_rc 0
	case $(cat "$cdir/curl.out") in
	"$tmp"/*) ;;
	*) fail "the work directory was not below TMPDIR: <$(cat "$cdir/curl.out")>" ;;
	esac
	assert_tmp_empty
}

t_workdir_removed_after_failure() {
	setup good "$wrong_hash"
	run_inst "$dir"
	assert_rc 1
	case $(cat "$cdir/curl.out") in
	"$tmp"/*) ;;
	*) fail "the work directory was not below TMPDIR: <$(cat "$cdir/curl.out")>" ;;
	esac
	assert_tmp_empty
}

t_workdir_removed_after_signal() {
	setup good
	CURL_TERM=1
	export CURL_TERM
	run_inst "$dir"
	assert_rc 1
	case $(cat "$cdir/curl.out") in
	"$tmp"/*) ;;
	*) fail "the work directory was not below TMPDIR: <$(cat "$cdir/curl.out")>" ;;
	esac
	assert_tmp_empty
	assert_dir_empty
}

t_directory_as_target_is_refused() {
	setup good
	mkdir "$dir/gitleaks"
	echo keep >"$dir/gitleaks/inner"
	run_inst "$dir"
	assert_rc 1
	assert_no_out
	assert_err "$dir/gitleaks is a directory"
	assert_eq "content of the install directory" gitleaks "$(ls -A "$dir")"
	assert_eq "content of the directory gitleaks" inner "$(ls -A "$dir/gitleaks")"
	assert_eq "inner file" keep "$(cat "$dir/gitleaks/inner")"
	assert_tmp_empty
}

t_failing_tool_leaves_nothing() {
	setup good
	failing "$1"
	run_inst "$dir"
	assert_rc 1
	assert_no_out
	assert_dir_empty
	assert_tmp_empty
}

t_failing_mv_message() {
	setup good
	failing mv
	run_inst "$dir"
	assert_err "cannot install gitleaks as $dir/gitleaks"
}

t_older_binary_is_replaced() {
	setup good
	printf 'old\n' >"$dir/gitleaks"
	chmod 644 "$dir/gitleaks"
	run_inst "$dir"
	assert_rc 0
	cmp -s "$fx/good/gitleaks" "$dir/gitleaks" || fail "the old file was not replaced"
	assert_eq "mode" -rwxr-xr-x "$(mode_of "$dir/gitleaks")"
	assert_eq "content of the install directory" gitleaks "$(ls -A "$dir")"
}

t_older_binary_kept_on_mismatch() {
	setup good "$wrong_hash"
	printf 'old\n' >"$dir/gitleaks"
	chmod 644 "$dir/gitleaks"
	run_inst "$dir"
	assert_rc 1
	assert_eq "old content" old "$(cat "$dir/gitleaks")"
	assert_eq "mode" -rw-r--r-- "$(mode_of "$dir/gitleaks")"
	assert_eq "content of the install directory" gitleaks "$(ls -A "$dir")"
}

t_older_binary_kept_on_failed_mv() {
	setup good
	printf 'old\n' >"$dir/gitleaks"
	failing mv
	run_inst "$dir"
	assert_rc 1
	assert_eq "old content" old "$(cat "$dir/gitleaks")"
	assert_eq "content of the install directory" gitleaks "$(ls -A "$dir")"
}

T hash_line_is_unique_and_64_hex "a pinned hash that is missing, doubled or not 64 lowercase hex characters, which the copy of the script could not replace" t_hash_line_is_unique
T version_equals_precommit_image_tag "the two pins of gitleaks drifting apart" t_version_matches_precommit
T success_installs_binary_with_mode_755 "the binary not installed, a wrong message, mode left at 700, stray files left in the directory" t_success_installs_binary
T curl_gets_fail_flag_https_only_and_exact_url "curl without -f, without --proto =https or with another URL" t_curl_arguments
T hash_mismatch_fails_before_tar "the hash compared after unpacking, a mismatch ignored, something installed" t_hash_mismatch_fails_before_unpacking
T curl_failure_installs_nothing "a failed download going on to unpack or install" t_curl_failure_installs_nothing
T missing_curl_is_named "curl not checked or another tool named" t_missing_tool curl
T missing_sha256sum_is_named "sha256sum not checked, so the download runs without a check" t_missing_tool sha256sum
T missing_tar_is_named "tar not checked, so the download happens before the failure" t_missing_tool tar
T wrong_version_installs_nothing "an unexpected gitleaks version installed" t_wrong_version_installs_nothing
T archive_without_member_fails "an archive without gitleaks accepted" t_archive_without_member_fails
T symlink_member_fails "a symbolic link as the member installed" t_symlink_member_fails
T no_argument_is_usage "a missing directory accepted" t_usage
T two_arguments_is_usage "a second argument ignored" t_usage a b
T empty_argument_is_usage "an empty directory name accepted" t_usage ''
T option_as_argument_is_usage "an option taken as the directory" t_usage -x
T missing_dir_fails "a missing directory created or ignored" t_missing_dir_fails
T file_as_dir_fails "a plain file accepted as the directory" t_file_as_dir_fails
T workdir_removed_after_success "the work directory left behind after success" t_workdir_removed_after_success
T workdir_removed_after_failure "the work directory left behind after a failure" t_workdir_removed_after_failure
T workdir_removed_after_signal "the work directory left behind after SIGTERM, because dash and ash skip the EXIT trap" t_workdir_removed_after_signal
T directory_as_target_is_refused "mv moving the binary into an existing directory gitleaks, or a leftover staged file" t_directory_as_target_is_refused
T failing_mv_leaves_nothing "a partial or staged file left when mv fails" t_failing_tool_leaves_nothing mv
T failing_chmod_leaves_nothing "a binary without mode 755 installed or a staged file left when chmod fails" t_failing_tool_leaves_nothing chmod
T failing_mv_is_reported "a failing mv ignored" t_failing_mv_message
T older_binary_is_replaced "an existing gitleaks not replaced on success, or left with its old mode" t_older_binary_is_replaced
T older_binary_kept_on_mismatch "an existing gitleaks removed or changed when the hash differs" t_older_binary_kept_on_mismatch
T older_binary_kept_on_failed_mv "an existing gitleaks destroyed before the new one is in place" t_older_binary_kept_on_failed_mv

echo "$total tests run, $passed passed, $failed failed"
[ "$failed" -eq 0 ]
