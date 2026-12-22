#!/bin/sh
# Tests for go-test-report.sh. A fake `go` on PATH answers `go test -json ...` with a canned JSON
# stream and a chosen exit status, and `go list ./...` with a canned package list. Every test
# works in its own directory below a temporary directory that this script creates and removes.
# No network, no real clock, no real go, no sleeping.
#
#   sh scripts/ci/go-test-report-test.sh
#
# Needs jq, awk and mktemp. GO_TEST_REPORT_SCRIPT may name another copy of go-test-report.sh (used
# to check that the tests fail for a defective script). Prints "ok <name>" or
# "FAIL <name>: <reason> (catches: <defect>)" per test, then the counts. Exit status: 0 if every
# test passed, 1 otherwise.
set -u

case $0 in
*/*) here=${0%/*} ;;
*) here=. ;;
esac
here=$(cd "$here" && pwd)
script=${GO_TEST_REPORT_SCRIPT:-$here/go-test-report.sh}
if [ ! -f "$script" ]; then
	echo "go-test-report.sh not found: $script" >&2
	exit 1
fi
SH=$(command -v sh) || exit 1
command -v jq >/dev/null 2>&1 || {
	echo "jq is needed to run these tests" >&2
	exit 1
}

base=$(mktemp -d "${TMPDIR:-/tmp}/go-test-report-test.XXXXXX") || exit 1
cleanup() {
	status=$?
	[ -n "$base" ] && rm -rf "$base"
	exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

# The fake go. FAKE_GO_JSON and FAKE_GO_LIST name the canned answers, FAKE_GO_STATUS and
# FAKE_GO_LIST_STATUS the exit statuses, FAKE_GO_LOG receives one line per call.
stubs=$base/stubs
mkdir -p "$stubs"
cat >"$stubs/go" <<'STUB'
#!/bin/sh
echo "$*" >>"$FAKE_GO_LOG"
case $1 in
test)
	[ ! -f "${FAKE_GO_JSON:-}" ] || cat "$FAKE_GO_JSON"
	exit "${FAKE_GO_STATUS:-0}"
	;;
list)
	if [ "${FAKE_GO_LIST_STATUS:-0}" -ne 0 ]; then
		echo "go: fake list failure" >&2
		exit "$FAKE_GO_LIST_STATUS"
	fi
	cat "$FAKE_GO_LIST"
	;;
*) exit 99 ;;
esac
STUB
chmod +x "$stubs/go"

# A PATH with every tool the script needs except jq, for the missing-jq test.
nojq=$base/nojq
mkdir -p "$nojq"
for tool in mktemp rm date nproc cat awk wc; do
	found=$(command -v "$tool") && ln -s "$found" "$nojq/$tool"
done
cp "$stubs/go" "$nojq/go"

orig_path=$PATH
HOME=$base
LC_ALL=C
export HOME LC_ALL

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
	mkdir -p "$cdir"
	: >"$cdir/canned.json"
	: >"$cdir/canned.list"
	: >"$cdir/go.log"
	PATH=$stubs:$orig_path
	export PATH
	FAKE_GO_JSON=$cdir/canned.json
	FAKE_GO_LIST=$cdir/canned.list
	FAKE_GO_LOG=$cdir/go.log
	FAKE_GO_STATUS=0
	FAKE_GO_LIST_STATUS=0
	export FAKE_GO_JSON FAKE_GO_LIST FAKE_GO_LOG FAKE_GO_STATUS FAKE_GO_LIST_STATUS
	reason=
	unset RUN_PATH
	"$@"
	if [ -z "$reason" ]; then
		passed=$((passed + 1))
		echo "ok $t_name"
	else
		failed=$((failed + 1))
		echo "FAIL $t_name:$reason (catches: $t_defect)"
	fi
}

# --- fixture helpers -----------------------------------------------------------------------------
# ev <json>: appends one line to the canned go test stream.
ev() { printf '%s\n' "$1" >>"$cdir/canned.json"; }
# pkgs <package>...: the canned answer of go list ./... (one package per line).
pkgs() { printf '%s\n' "$@" >"$cdir/canned.list"; }
# pass_test <package> <test> <seconds>: run and pass events of one test.
pass_test() {
	ev "{\"Action\":\"run\",\"Package\":\"$1\",\"Test\":\"$2\"}"
	ev "{\"Action\":\"pass\",\"Package\":\"$1\",\"Test\":\"$2\",\"Elapsed\":$3}"
}
# pass_pkg <package> <seconds>: the package-level pass event.
pass_pkg() { ev "{\"Action\":\"pass\",\"Package\":\"$1\",\"Elapsed\":$2}"; }

# run_report <go test arguments>: runs the script in the fixture directory.
run_report() {
	(cd "$cdir" && PATH=${RUN_PATH:-$PATH} "$SH" "$script" "$cdir/result.json" -- "$@") </dev/null >"$cdir/out" 2>"$cdir/err"
	rc=$?
}

assert_rc() { assert_eq "exit status" "$1" "$rc"; }
has_line() { grep -Fxq -- "$1" "$cdir/out"; }
assert_line() { has_line "$1" || fail "stdout lacks the line <$1>"; }
refute_line() { ! has_line "$1" || fail "stdout has the line <$1>"; }
assert_err_line() { grep -Fxq -- "$1" "$cdir/err" || fail "stderr lacks the line <$1>"; }
# section <header>: the lines of stdout after the header line, up to the next "--- " line.
section() { awk -v h="$1" '$0 == h { on = 1; next } /^--- / { on = 0 } on' "$cdir/out"; }

# --- the tests -----------------------------------------------------------------------------------
# 1: two passing packages, one without test files; counts worked out from the fixture:
# tests TestA, TestA/sub, TestB pass (3); packages ex/a, ex/b pass (2), ex/c skip (1).
t_all_pass() {
	pass_test ex/a TestA 0.5
	pass_test ex/a TestA/sub 0.25
	pass_pkg ex/a 0.75
	pass_test ex/b TestB 1
	pass_pkg ex/b 1.5
	ev '{"Action":"skip","Package":"ex/c","Elapsed":0}'
	pkgs ex/a ex/b ex/c
	run_report -race ./...
	assert_rc 0
	assert_line "json events: 9, unparsed lines: 0"
	assert_line "tests (with subtests): pass 3, fail 0, skip 0"
	assert_line "packages: pass 2, fail 0, skip 1 (no test files), build failures 0"
	assert_line "result: ok"
	assert_eq "failures section" "" "$(section '--- failures')"
	assert_eq "stderr" "" "$(cat "$cdir/err")"
}

# The arguments after -- reach go test unchanged, after -json.
t_arguments_reach_go_test() {
	pass_pkg ex/a 1
	pkgs ex/a
	run_report -race -shuffle=on -count=1 -timeout 25m ./...
	assert_rc 0
	assert_eq "go calls" "test -json -race -shuffle=on -count=1 -timeout 25m ./...${nl}list ./..." "$(cat "$cdir/go.log")"
	assert_eq "json file" "$(cat "$cdir/canned.json")" "$(cat "$cdir/result.json")"
}
nl='
'

# 2: a failed test prints its own output and the seed of its package, not the output of a passed
# test and not the seed of a passed package.
t_test_fail() {
	ev '{"Action":"output","Package":"ex/a","Output":"-test.shuffle 4242\n"}'
	ev '{"Action":"run","Package":"ex/a","Test":"TestGood"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestGood","Output":"good-output-marker\n"}'
	ev '{"Action":"pass","Package":"ex/a","Test":"TestGood","Elapsed":0.1}'
	ev '{"Action":"run","Package":"ex/a","Test":"TestBad"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestBad","Output":"    bad_test.go:7: boom\n"}'
	ev '{"Action":"fail","Package":"ex/a","Test":"TestBad","Elapsed":0.2}'
	ev '{"Action":"fail","Package":"ex/a","Elapsed":0.4}'
	ev '{"Action":"output","Package":"ex/b","Output":"-test.shuffle 777\n"}'
	pass_pkg ex/b 0.1
	pkgs ex/a ex/b
	run_report -race ./...
	assert_rc 1
	assert_line "--- FAIL: ex/a TestBad"
	assert_line "    bad_test.go:7: boom"
	assert_line "shuffle seed of ex/a: 4242"
	refute_line "good-output-marker"
	refute_line "shuffle seed of ex/b: 777"
	assert_line "tests (with subtests): pass 1, fail 1, skip 0"
	assert_line "packages: pass 1, fail 1, skip 0 (no test files), build failures 0"
	assert_line "result: FAIL (the events show a failure)"
}

# 3: a package fails with no failed test (TestMain panic, timeout).
t_package_fail_without_test_fail() {
	pass_test ex/a TestA 0.1
	ev '{"Action":"output","Package":"ex/a","Output":"panic: TestMain exploded\n"}'
	ev '{"Action":"fail","Package":"ex/a","Elapsed":0.3}'
	pass_pkg ex/b 0.1
	ev '{"Action":"output","Package":"ex/b","Output":"ok-output-marker\n"}'
	pkgs ex/a ex/b
	run_report -race ./...
	assert_rc 1
	assert_line "--- FAIL (package, no failed test): ex/a"
	assert_line "panic: TestMain exploded"
	refute_line "ok-output-marker"
	assert_line "packages: pass 1, fail 1, skip 0 (no test files), build failures 0"
}

# 4: build failures print the build output of their own ImportPath. ex/c has build output but no
# build-fail event and must not be printed; ex/a and ex/b fail and each gets its own text.
t_build_fail_prints_its_own_output() {
	ev '{"ImportPath":"ex/a [ex/a.test]","Action":"build-output","Output":"a.go:3: undefined: X\n"}'
	ev '{"ImportPath":"ex/b [ex/b.test]","Action":"build-output","Output":"b.go:9: syntax error\n"}'
	ev '{"ImportPath":"ex/c [ex/c.test]","Action":"build-output","Output":"c.go:1: warning only\n"}'
	ev '{"ImportPath":"ex/a [ex/a.test]","Action":"build-fail"}'
	ev '{"ImportPath":"ex/b [ex/b.test]","Action":"build-fail"}'
	ev '{"Action":"fail","Package":"ex/a","FailedBuild":"ex/a [ex/a.test]"}'
	ev '{"Action":"fail","Package":"ex/b","FailedBuild":"ex/b [ex/b.test]"}'
	pass_pkg ex/c 0.1
	pkgs ex/a ex/b ex/c
	run_report -race ./...
	assert_rc 1
	assert_eq "build failure section" "--- BUILD FAIL: ex/a [ex/a.test]${nl}a.go:3: undefined: X${nl}--- BUILD FAIL: ex/b [ex/b.test]${nl}b.go:9: syntax error" \
		"$(awk '/^--- BUILD FAIL: /{on=1} /^--- summary/{on=0} on' "$cdir/out")"
	refute_line "c.go:1: warning only"
	assert_line "packages: pass 1, fail 2, skip 0 (no test files), build failures 2"
	# A failed build is reported once, as a build failure, not as a package without a failed test.
	refute_line "--- FAIL (package, no failed test): ex/a"
}

# A build-fail event alone (no package-level fail event) is still a failure.
t_build_fail_event_alone_fails() {
	ev '{"ImportPath":"ex/a [ex/a.test]","Action":"build-fail"}'
	pass_pkg ex/b 0.1
	pkgs ex/b
	run_report -race ./...
	assert_rc 1
	assert_line "packages: pass 1, fail 0, skip 0 (no test files), build failures 1"
	assert_line "result: FAIL (the events show a failure)"
}

# 5: go's status is never lowered, even if the JSON shows only passes.
t_go_exit_1_with_passing_json_stays_1() {
	pass_test ex/a TestA 0.1
	pass_pkg ex/a 0.1
	pkgs ex/a
	FAKE_GO_STATUS=1
	run_report -race ./...
	assert_rc 1
	assert_line "go test exit status: 1"
	assert_line "result: FAIL (go test exited with 1)"
}

# 6: go's own status is kept, also when the events show a failure that would be status 1.
t_go_exit_2_is_kept() {
	pass_pkg ex/a 0.1
	pkgs ex/a
	FAKE_GO_STATUS=2
	run_report -race ./...
	assert_rc 2
	assert_line "result: FAIL (go test exited with 2)"
}
t_go_exit_3_with_failed_test_is_kept() {
	ev '{"Action":"fail","Package":"ex/a","Test":"TestBad","Elapsed":0.1}'
	ev '{"Action":"fail","Package":"ex/a","Elapsed":0.1}'
	pkgs ex/a
	FAKE_GO_STATUS=3
	run_report -race ./...
	assert_rc 3
}

# 7: a line that is not JSON, with go at 0, is a report error and is counted.
t_non_json_line_is_report_error() {
	pass_pkg ex/a 0.1
	printf '%s\n' 'this is not json' >>"$cdir/canned.json"
	pkgs ex/a
	run_report -race ./...
	assert_rc 2
	assert_line "json events: 1, unparsed lines: 1"
	assert_err_line "report error: 1 line(s) of $cdir/result.json are not JSON objects"
	assert_line "result: report error"
}
# A valid JSON value that is not an object (a number, an array) counts as unparsed too.
t_non_object_json_is_report_error() {
	pass_pkg ex/a 0.1
	printf '%s\n' '42' '[1]' >>"$cdir/canned.json"
	pkgs ex/a
	run_report -race ./...
	assert_rc 2
	assert_line "json events: 1, unparsed lines: 2"
}
# A truncated last line (timeout kill in the middle of a write) is not silently dropped.
t_truncated_last_line_is_report_error() {
	pass_pkg ex/a 0.1
	printf '%s' '{"Action":"pass","Package":"ex/b","Elap' >>"$cdir/canned.json"
	pkgs ex/a ex/b
	run_report -race ./...
	assert_rc 2
	assert_line "json events: 1, unparsed lines: 1"
}

# 8: the package count must match go list ./... in both directions.
t_fewer_packages_than_listed_is_report_error() {
	pass_pkg ex/a 0.1
	pkgs ex/a ex/b
	run_report -race ./...
	assert_rc 2
	assert_err_line "report error: go list ./... has 2 package(s), the test events have 1"
}
t_more_packages_than_listed_is_report_error() {
	pass_pkg ex/a 0.1
	pass_pkg ex/b 0.1
	pkgs ex/a
	run_report -race ./...
	assert_rc 2
	assert_err_line "report error: go list ./... has 1 package(s), the test events have 2"
}
# Two package-level events of one package count once.
t_repeated_package_event_counts_once() {
	pass_pkg ex/a 0.1
	pass_pkg ex/a 0.1
	pkgs ex/a
	run_report -race ./...
	assert_rc 0
}

# 9: no events at all.
t_empty_json_is_report_error() {
	pkgs ex/a
	run_report -race ./...
	assert_rc 2
	assert_line "json events: 0, unparsed lines: 0"
	assert_err_line "report error: no test events in $cdir/result.json"
}
t_blank_lines_only_is_report_error() {
	printf '\n\n  \n' >"$cdir/canned.json"
	pkgs ex/a
	run_report -race ./...
	assert_rc 2
	assert_line "json events: 0, unparsed lines: 0"
}
t_unwritable_json_path_is_report_error() {
	pass_pkg ex/a 0.1
	pkgs ex/a
	(cd "$cdir" && "$SH" "$script" "$cdir/no/such/dir/result.json" -- -race ./...) </dev/null >"$cdir/out" 2>"$cdir/err"
	rc=$?
	assert_rc 2
	assert_err_line "report error: cannot write $cdir/no/such/dir/result.json"
	assert_eq "go calls" "" "$(cat "$cdir/go.log")"
}

# 10: go list fails.
t_go_list_failure_is_report_error() {
	pass_pkg ex/a 0.1
	pkgs ex/a
	FAKE_GO_LIST_STATUS=1
	run_report -race ./...
	assert_rc 2
	assert_err_line "go: fake list failure"
	assert_err_line "report error: go list ./... failed"
}
# A failed go list does not hide a real failure: status 1 wins over the report error.
t_go_list_failure_does_not_hide_a_test_failure() {
	ev '{"Action":"fail","Package":"ex/a","Test":"TestBad","Elapsed":0.1}'
	ev '{"Action":"fail","Package":"ex/a","Elapsed":0.1}'
	FAKE_GO_LIST_STATUS=1
	run_report -race ./...
	assert_rc 1
}

# 11: usage errors; go is not called and no file is written.
t_usage() {
	(cd "$cdir" && "$SH" "$script" "$@") </dev/null >"$cdir/out" 2>"$cdir/err"
	rc=$?
	assert_rc 2
	assert_eq "stderr" "usage: sh go-test-report.sh <json-file> -- <go test arguments>" "$(cat "$cdir/err")"
	assert_eq "stdout" "" "$(cat "$cdir/out")"
	assert_eq "go calls" "" "$(cat "$cdir/go.log")"
}

# 12: skipped tests are listed by name, once, and passed tests are not.
t_skipped_tests_listed() {
	ev '{"Action":"skip","Package":"ex/b","Test":"TestS2","Elapsed":0}'
	ev '{"Action":"skip","Package":"ex/a","Test":"TestS1","Elapsed":0}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestS1","Output":"skip reason\n"}'
	ev '{"Action":"skip","Package":"ex/a","Test":"TestS1","Elapsed":0}'
	pass_test ex/a TestPassed 0.1
	pass_pkg ex/a 0.1
	pass_pkg ex/b 0.1
	pkgs ex/a ex/b
	run_report -race ./...
	assert_rc 0
	assert_eq "skipped section" "ex/a TestS1${nl}ex/b TestS2" "$(section '--- skipped tests')"
	assert_line "tests (with subtests): pass 1, fail 0, skip 3"
}

# 13: the slowest list. n top-level tests take 1..n seconds; subtests take 99 s and are not listed.
# Expected: the min(n, 30) slowest, longest first.
slowest_fixture() {
	i=1
	while [ "$i" -le "$1" ]; do
		pass_test ex/a "TestT$i" "$i"
		i=$((i + 1))
	done
	pass_test ex/a TestT1/sub 99
	pass_pkg ex/a 5
	pkgs ex/a
}
t_slowest_list() {
	slowest_fixture "$1"
	run_report -race ./...
	assert_rc 0
	top=$(($1 < 30 ? $1 : 30))
	want=$(awk -v n="$1" -v top="$top" 'BEGIN { for (i = n; i > n - top; i--) printf "%ds ex/a TestT%d\n", i, i }')
	assert_eq "slowest section" "$want" "$(section '--- 30 slowest top-level tests')"
	assert_eq "number of entries" "$top" "$(section '--- 30 slowest top-level tests' | wc -l | tr -d ' ')"
}

# A timeout: the package fails, one test never got a terminal event. Its output is printed under
# the unfinished-test header; a finished passing test of the same package is not printed.
t_timeout_prints_unfinished_test() {
	ev '{"Action":"run","Package":"ex/a","Test":"TestDone"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestDone","Output":"done-output-marker\n"}'
	ev '{"Action":"pass","Package":"ex/a","Test":"TestDone","Elapsed":0.1}'
	ev '{"Action":"run","Package":"ex/a","Test":"TestHang"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestHang","Output":"panic: test timed out after 25m0s\n"}'
	ev '{"Action":"output","Package":"ex/a","Output":"FAIL\tex/a\t1500.000s\n"}'
	ev '{"Action":"fail","Package":"ex/a","Elapsed":1500}'
	pkgs ex/a
	FAKE_GO_STATUS=1
	run_report -race ./...
	assert_rc 1
	assert_line "--- unfinished test: ex/a TestHang"
	assert_line "panic: test timed out after 25m0s"
	refute_line "done-output-marker"
	refute_line "--- unfinished test: ex/a TestDone"
	assert_line "--- FAIL (package, no failed test): ex/a"
}
# The same without go's status (a test double that exits 0): the events alone give exit 1.
t_timeout_events_alone_exit_1() {
	ev '{"Action":"run","Package":"ex/a","Test":"TestHang"}'
	ev '{"Action":"fail","Package":"ex/a","Elapsed":1500}'
	pkgs ex/a
	run_report -race ./...
	assert_rc 1
	assert_line "--- unfinished test: ex/a TestHang"
}

# The shape of real go 1.26 output (go test -json -timeout 2s on a throwaway module with a failing
# TestFailing and a sleeping TestHang): the panic and the goroutine dump are attributed to the
# running test, the package-level output is only the FAIL line. The goroutine dump is cut short.
timeout_fixture() {
	ev '{"Action":"start","Package":"ex/a"}'
	ev '{"Action":"run","Package":"ex/a","Test":"TestFailing"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestFailing","Output":"=== RUN   TestFailing\n"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestFailing","Output":"    a_test.go:8: failing-marker\n"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestFailing","Output":"--- FAIL: TestFailing (0.00s)\n"}'
	ev '{"Action":"fail","Package":"ex/a","Test":"TestFailing","Elapsed":0}'
	ev '{"Action":"run","Package":"ex/a","Test":"TestHang"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestHang","Output":"=== RUN   TestHang\n"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestHang","Output":"panic: test timed out after 2s\n"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestHang","Output":"\trunning tests:\n"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestHang","Output":"\t\tTestHang (2s)\n"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestHang","Output":"\n"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestHang","Output":"goroutine 9 [running]:\n"}'
	ev '{"Action":"output","Package":"ex/a","Output":"FAIL\tex/a\t2.007s\n"}'
	ev '{"Action":"fail","Package":"ex/a","Elapsed":2.008}'
	pkgs ex/a
	FAKE_GO_STATUS=1
}
# A package with a failed test and an unfinished test: the package header with the new wording, the
# package-level output, then the unfinished test with its panic output and running-tests list.
t_timeout_with_failed_test_prints_package_and_unfinished_test() {
	timeout_fixture
	run_report -race ./...
	assert_rc 1
	assert_line "--- FAIL (package, with failed test and unfinished test): ex/a"
	refute_line "--- FAIL (package, no failed test): ex/a"
	assert_eq "package output" "FAIL	ex/a	2.007s" "$(section '--- FAIL (package, with failed test and unfinished test): ex/a')"
	assert_line "--- unfinished test: ex/a TestHang"
	assert_line "panic: test timed out after 2s"
	want=$(printf '%s\n' '=== RUN   TestHang' 'panic: test timed out after 2s' '	running tests:' '		TestHang (2s)' '' 'goroutine 9 [running]:')
	assert_eq "unfinished test output" "$want" "$(section '--- unfinished test: ex/a TestHang')"
	assert_line "--- FAIL: ex/a TestFailing"
	refute_line "--- unfinished test: ex/a TestFailing"
}
# A failed test and no unfinished test: the failed test is printed, the package adds no header.
t_failed_test_without_unfinished_test_prints_no_package_header() {
	ev '{"Action":"run","Package":"ex/a","Test":"TestFailing"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestFailing","Output":"=== RUN   TestFailing\n"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestFailing","Output":"    a_test.go:8: failing-marker\n"}'
	ev '{"Action":"output","Package":"ex/a","Test":"TestFailing","Output":"--- FAIL: TestFailing (0.00s)\n"}'
	ev '{"Action":"fail","Package":"ex/a","Test":"TestFailing","Elapsed":0}'
	ev '{"Action":"output","Package":"ex/a","Output":"FAIL\n"}'
	ev '{"Action":"output","Package":"ex/a","Output":"FAIL\tex/a\t0.003s\n"}'
	ev '{"Action":"fail","Package":"ex/a","Elapsed":0.004}'
	pkgs ex/a
	FAKE_GO_STATUS=1
	run_report -race ./...
	assert_rc 1
	assert_line "--- FAIL: ex/a TestFailing"
	assert_line "    a_test.go:8: failing-marker"
	assert_eq "package headers" "0" "$(grep -c '^--- FAIL (package' "$cdir/out")"
	assert_eq "unfinished headers" "0" "$(grep -c '^--- unfinished test' "$cdir/out")"
	refute_line "FAIL	ex/a	0.003s"
}

# Non-JSON lines: 25 lines, only the first 20 are printed.
t_non_json_lines_capped_at_20() {
	pass_pkg ex/a 0.1
	i=1
	while [ "$i" -le 25 ]; do
		printf 'garbage line %s\n' "$i" >>"$cdir/canned.json"
		i=$((i + 1))
	done
	pkgs ex/a
	run_report -race ./...
	assert_rc 2
	assert_line "json events: 1, unparsed lines: 25"
	assert_line "first non-JSON lines (at most 20, cut at 200 characters):"
	want=$(awk 'BEGIN { for (i = 1; i <= 20; i++) printf "garbage line %d\n", i }')
	assert_eq "printed non-JSON lines" "$want" "$(grep '^garbage line ' "$cdir/out")"
}
# Exactly 20 bad lines are all printed (boundary).
t_non_json_lines_20_all_printed() {
	pass_pkg ex/a 0.1
	i=1
	while [ "$i" -le 20 ]; do
		printf 'garbage line %s\n' "$i" >>"$cdir/canned.json"
		i=$((i + 1))
	done
	pkgs ex/a
	run_report -race ./...
	assert_rc 2
	assert_eq "number of printed lines" 20 "$(grep -c '^garbage line ' "$cdir/out")"
}
# A 500-character line is cut to 200; a short line is not changed.
t_non_json_line_cut_at_200() {
	pass_pkg ex/a 0.1
	awk 'BEGIN { s = ""; for (i = 0; i < 500; i++) s = s "x"; print s }' >>"$cdir/canned.json"
	printf 'short bad line\n' >>"$cdir/canned.json"
	pkgs ex/a
	run_report -race ./...
	assert_rc 2
	want=$(awk 'BEGIN { s = ""; for (i = 0; i < 200; i++) s = s "x"; print s }')
	assert_line "$want"
	assert_line "short bad line"
	assert_eq "x lines" 1 "$(grep -c '^xxxxxxxxxx' "$cdir/out")"
}
# Valid input prints no non-JSON header.
t_no_non_json_header_for_clean_input() {
	pass_pkg ex/a 0.1
	pkgs ex/a
	run_report -race ./...
	assert_rc 0
	refute_line "first non-JSON lines (at most 20, cut at 200 characters):"
}

# A count mismatch is no report error while go itself failed; go's status is kept.
t_count_mismatch_ignored_when_go_failed() {
	pass_pkg ex/a 0.1
	pkgs ex/a ex/b
	FAKE_GO_STATUS=1
	run_report -race ./...
	assert_rc 1
	assert_eq "stderr" "" "$(cat "$cdir/err")"
	assert_line "result: FAIL (go test exited with 1)"
}
t_count_mismatch_ignored_when_go_failed_with_2() {
	pass_pkg ex/a 0.1
	pkgs ex/a ex/b
	FAKE_GO_STATUS=2
	run_report -race ./...
	assert_rc 2
	assert_eq "stderr" "" "$(cat "$cdir/err")"
}
# A failing go list is still reported when go failed, and go's status is kept.
t_go_list_failure_reported_when_go_failed() {
	pass_pkg ex/a 0.1
	FAKE_GO_STATUS=3
	FAKE_GO_LIST_STATUS=1
	run_report -race ./...
	assert_rc 3
	assert_err_line "report error: go list ./... failed"
}

# The label of the first-event time.
t_first_test_label() {
	ev '{"Time":"2026-01-01T00:00:00Z","Action":"run","Package":"ex/a","Test":"TestA"}'
	pass_pkg ex/a 0.1
	pkgs ex/a
	run_report -race ./...
	grep -q '^time until the first test started (incl. build): ' "$cdir/out" || fail "label missing"
}

# 14: without jq the script never reports success.
t_missing_jq_is_not_success() {
	pass_pkg ex/a 0.1
	pkgs ex/a
	RUN_PATH=$nojq
	if PATH=$nojq command -v jq >/dev/null 2>&1; then
		fail "jq is still on the PATH of the test, the test proves nothing"
	fi
	run_report -race ./...
	assert_rc 2
	assert_line "result: report error"
	refute_line "result: ok"
}

T all_pass_exits_0_and_counts_are_right "counts wrong, a pass reported as failure, noise on stderr" t_all_pass
T arguments_reach_go_test_unchanged "arguments dropped or reordered, -json missing, JSON file not written" t_arguments_reach_go_test
T failed_test_prints_output_and_seed "failed output or shuffle seed missing, output or seed of passed things printed" t_test_fail
T package_fail_without_failed_test_prints_package_output "a TestMain panic or timeout passes silently or without its output" t_package_fail_without_test_fail
T build_fail_prints_build_output_of_its_import_path "build output of another package printed (N5), or none" t_build_fail_prints_its_own_output
T build_fail_event_alone_exits_1 "build-fail events ignored when no package event follows" t_build_fail_event_alone_fails
T go_exit_1_with_passing_json_stays_1 "go's failure lowered or lost because the JSON looks clean" t_go_exit_1_with_passing_json_stays_1
T go_exit_2_is_kept "go's status replaced by the report's own" t_go_exit_2_is_kept
T go_exit_3_with_failed_test_is_kept "go's status lowered to 1 by a seen failure" t_go_exit_3_with_failed_test_is_kept
T non_json_line_exits_2_and_is_counted "an unparsable line dropped silently" t_non_json_line_is_report_error
T non_object_json_exits_2 "a JSON number or array accepted as an event" t_non_object_json_is_report_error
T truncated_last_line_exits_2 "a line cut off by a kill dropped silently" t_truncated_last_line_is_report_error
T fewer_events_than_listed_packages_exits_2 "a package that never reported goes unnoticed" t_fewer_packages_than_listed_is_report_error
T more_events_than_listed_packages_exits_2 "the count check done in one direction only" t_more_packages_than_listed_is_report_error
T repeated_package_event_counts_once "a duplicated package event counted twice" t_repeated_package_event_counts_once
T empty_json_exits_2 "no events at all reported as ok" t_empty_json_is_report_error
T blank_lines_only_exits_2 "blank lines counted as events or accepted" t_blank_lines_only_is_report_error
T unwritable_json_path_exits_2_without_running_go "a missing output file ignored, go run anyway" t_unwritable_json_path_is_report_error
T go_list_failure_exits_2 "a failing go list ignored" t_go_list_failure_is_report_error
T go_list_failure_does_not_hide_test_failure "a report error replacing the failure status 1" t_go_list_failure_does_not_hide_a_test_failure
T no_arguments_is_usage "missing arguments accepted" t_usage
T only_json_file_is_usage "a missing separator and arguments accepted" t_usage result.json
T two_arguments_is_usage "separator without go arguments accepted" t_usage result.json --
T missing_separator_is_usage "the second argument taken as go argument without --" t_usage result.json -race ./...
T separator_in_third_place_is_usage "the separator searched anywhere instead of in place" t_usage result.json -race -- ./...
T skipped_tests_are_listed_by_name_once "skips only counted, not named, or named twice" t_skipped_tests_listed
T slowest_list_of_29_has_29_entries "padding or an off-by-one below the limit" t_slowest_list 29
T slowest_list_of_30_has_30_entries "the limit cut one too early" t_slowest_list 30
T slowest_list_of_31_has_30_entries_longest_first "the limit missing or one too many, wrong order, subtests listed" t_slowest_list 31
T missing_jq_is_never_success "a pipeline or unchecked jq hiding its failure behind a clean exit" t_missing_jq_is_not_success
T timeout_prints_output_of_unfinished_test_not_of_finished_ones "a timeout shows no test output, or output of passed tests is dumped" t_timeout_prints_unfinished_test
T timeout_events_alone_exit_1 "an unfinished test only found if go's status is nonzero" t_timeout_events_alone_exit_1
T timeout_with_failed_test_prints_package_and_unfinished_test "package-level output and panic lost when the package also has a failed test" t_timeout_with_failed_test_prints_package_and_unfinished_test
T failed_test_without_unfinished_test_prints_no_package_header "package header printed as noise when no test is unfinished" t_failed_test_without_unfinished_test_prints_no_package_header
T non_json_lines_are_capped_at_20 "all bad lines flooding the log, or too few printed" t_non_json_lines_capped_at_20
T exactly_20_non_json_lines_are_all_printed "the cap off by one" t_non_json_lines_20_all_printed
T long_non_json_line_is_cut_at_200 "a 500-character line printed whole, or short lines altered" t_non_json_line_cut_at_200
T clean_input_prints_no_non_json_header "the header printed without bad lines" t_no_non_json_header_for_clean_input
T count_mismatch_is_ignored_when_go_failed_with_1 "a count report error on top of go's failure" t_count_mismatch_ignored_when_go_failed
T count_mismatch_is_ignored_when_go_failed_with_2 "a count report error on top of go's failure" t_count_mismatch_ignored_when_go_failed_with_2
T go_list_failure_is_reported_when_go_failed "go list failure hidden because go failed" t_go_list_failure_reported_when_go_failed
T first_test_label_includes_build "the old label that hid the build time" t_first_test_label

echo "$total tests run, $passed passed, $failed failed"
[ "$failed" -eq 0 ]
