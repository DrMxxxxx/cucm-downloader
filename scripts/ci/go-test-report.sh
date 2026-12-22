#!/bin/sh
# Runs `go test -json` and prints a report of the result, so a CI log shows what failed, how long
# each package took and which tests are the slowest.
#
# Usage, from the Go module directory:  sh go-test-report.sh <json-file> -- <go test arguments>
#   The arguments go to `go test -json` unchanged. The JSON stream is written to <json-file>.
#
# Exit status:
#   go's own status, if it is not 0 (the report never lowers it);
#   1 if go exited 0 but the report found a failure;
#   2 if the report itself failed (usage, unparsable input, no events, a package count that does
#     not match `go list ./...`, a failing jq or go list);
#   0 otherwise.
#
# Only the whole-module run is supported: the last argument is ./... and there is no -tags, because
# the package count check uses `go list ./...` (skipped when go itself failed).
#
# No jq pipelines: every jq call writes to a file and its status is checked, because a pipeline
# would hide a jq failure behind the status of the last command.
set -u

top_slowest=30
unparsed_cap=20
unparsed_len=200
usage="usage: sh go-test-report.sh <json-file> -- <go test arguments>"

if [ "$#" -lt 3 ] || [ "$2" != "--" ]; then
	echo "$usage" >&2
	exit 2
fi
json=$1
shift 2

work=$(mktemp -d) || {
	echo "report error: no temporary directory" >&2
	exit 2
}
trap 'rm -rf "$work"' EXIT

report_error=0
fail_report() {
	echo "report error: $1" >&2
	report_error=1
}

# jq_to NAME ARGS...: runs jq over the parsed events and keeps the output in $work/NAME.
jq_to() {
	name=$1
	shift
	if ! jq "$@" "$events" >"$work/$name"; then
		fail_report "jq failed for $name"
		: >"$work/$name"
	fi
}

# A subshell: a failed redirect of the special builtin `:` would end the whole script in some shells.
if ! ( : >"$json" ) 2>/dev/null; then
	echo "report error: cannot write $json" >&2
	exit 2
fi

started=$(date +%s)
status=0
go test -json "$@" >"$json" || status=$?

echo "=== go test report ==="
cpus=$(nproc 2>/dev/null || echo n/a)
echo "nproc: $cpus"
if [ -r /sys/fs/cgroup/cpu.max ]; then
	echo "cgroup cpu.max: $(cat /sys/fs/cgroup/cpu.max)"
elif [ -r /sys/fs/cgroup/cpu/cpu.cfs_quota_us ] && [ -r /sys/fs/cgroup/cpu/cpu.cfs_period_us ]; then
	echo "cgroup cpu quota/period: $(cat /sys/fs/cgroup/cpu/cpu.cfs_quota_us)/$(cat /sys/fs/cgroup/cpu/cpu.cfs_period_us)"
else
	echo "cgroup cpu limit: none found"
fi
echo "go test exit status: $status"

# Parse the stream line by line: a line that is not a JSON object is counted, not fatal for jq.
events="$work/events.json"
if ! jq -cR 'fromjson? | select(type == "object")' "$json" >"$events"; then
	fail_report "jq failed to read $json"
	: >"$events"
fi
nonempty=$(awk 'NF { n++ } END { print n + 0 }' "$json")
parsed=$(wc -l <"$events")
parsed=$((parsed + 0))
unparsed=$((nonempty - parsed))
echo "json events: $parsed, unparsed lines: $unparsed"
if [ "$unparsed" -ne 0 ]; then
	fail_report "$unparsed line(s) of $json are not JSON objects"
	if jq -nRr --argjson cap "$unparsed_cap" --argjson len "$unparsed_len" '
		limit($cap; inputs | select(test("\\S") and ((try (fromjson | type == "object") catch false) | not)) | .[0:$len])' \
		"$json" >"$work/unparsed"; then
		echo "first non-JSON lines (at most $unparsed_cap, cut at $unparsed_len characters):"
		cat "$work/unparsed"
	else
		fail_report "jq failed to list the non-JSON lines"
	fi
fi
if [ "$parsed" -eq 0 ]; then
	fail_report "no test events in $json"
fi

# One row: test pass, fail, skip; package pass, fail, skip; build-fail events; distinct packages.
jq_to counts -rs '
	def n(f): [.[] | select(f)] | length;
	[ n(.Test != null and .Action == "pass"), n(.Test != null and .Action == "fail"),
	  n(.Test != null and .Action == "skip"),
	  n(.Test == null and .Action == "pass"), n(.Test == null and .Action == "fail"),
	  n(.Test == null and .Action == "skip"), n(.Action == "build-fail"),
	  ([.[] | select(.Test == null and (.Action | IN("pass", "fail", "skip"))) | .Package] | unique | length)
	] | @tsv'
t_pass=0 t_fail=0 t_skip=0 p_pass=0 p_fail=0 p_skip=0 b_fail=0 p_seen=0
read -r t_pass t_fail t_skip p_pass p_fail p_skip b_fail p_seen <"$work/counts" || true
: "${t_pass:=0}" "${t_fail:=0}" "${t_skip:=0}" "${p_pass:=0}" "${p_fail:=0}" "${p_skip:=0}" "${b_fail:=0}" "${p_seen:=0}"

# Failures in detail: failed tests with their output, failed packages without a failed test
# (TestMain panic, timeout), and build failures with the build output of their ImportPath.
jq_to failed_tests -rs '
	[.[] | select(.Test != null)] | group_by([.Package, .Test])[]
	| select(any(.[]; .Action == "fail"))
	| "--- FAIL: \(.[0].Package) \(.[0].Test)",
	  (.[] | select(.Action == "output") | .Output | rtrimstr("\n"))'
jq_to failed_packages -rs '
	. as $all
	| ([.[] | select(.Test != null and .Action == "fail") | .Package] | unique) as $with_failed_test
	| [.[] | select(.Test == null and .Action == "fail" and .FailedBuild == null) | .Package] | unique[]
	| . as $p
	| [[$all[] | select(.Package == $p and .Test != null)] | group_by(.Test)[]
	    | select(any(.[]; .Action == "pass" or .Action == "fail" or .Action == "skip") | not)] as $unfinished
	| ($with_failed_test | index($p) != null) as $has_failed_test
	| select(($has_failed_test | not) or ($unfinished | length > 0))
	| "--- FAIL (package\(if $has_failed_test then ", with failed test and unfinished test" else ", no failed test" end)): \($p)",
	  ($all[] | select(.Package == $p and .Test == null and .Action == "output") | .Output | rtrimstr("\n")),
	  ($unfinished[]
	    | "--- unfinished test: \($p) \(.[0].Test)",
	      (.[] | select(.Action == "output") | .Output | rtrimstr("\n")))'
jq_to build_failures -rs '
	. as $all
	| $all[] | select(.Action == "build-fail") | .ImportPath as $ip
	| "--- BUILD FAIL: \($ip)",
	  ($all[] | select(.Action == "build-output" and .ImportPath == $ip) | .Output | rtrimstr("\n"))'
jq_to seeds -rs '
	([.[] | select(.Test == null and .Action == "fail") | .Package] | unique) as $failed
	| .[] | select(.Action == "output" and .Test == null and ((.Output // "") | startswith("-test.shuffle "))
	    and (.Package | IN($failed[])))
	| "shuffle seed of \(.Package): \(.Output | rtrimstr("\n") | ltrimstr("-test.shuffle "))"'

# Timing and the skipped tests.
jq_to package_lines -r '
	def secs: (. * 1000 | round) / 1000;
	select(.Test == null and (.Action == "pass" or .Action == "fail"))
	| "\(if .Action == "pass" then "ok  " else "FAIL" end) \(.Package) \((.Elapsed // 0) | secs)s"'
jq_to package_times -rs '
	def secs: (. * 1000 | round) / 1000;
	[.[] | select(.Test == null and (.Action == "pass" or .Action == "fail"))]
	| sort_by(-(.Elapsed // 0))[] | "\((.Elapsed // 0) | secs)s \(.Package)"'
jq_to slowest_tests -rs --argjson top "$top_slowest" '
	def secs: (. * 1000 | round) / 1000;
	[.[] | select(.Test != null and (.Test | contains("/") | not) and (.Action == "pass" or .Action == "fail"))]
	| sort_by(-(.Elapsed // 0))[:$top][] | "\((.Elapsed // 0) | secs)s \(.Package) \(.Test)"'
jq_to skipped_tests -rs '
	[.[] | select(.Test != null and .Action == "skip") | "\(.Package) \(.Test)"] | unique[]'
jq_to first_event -rs --argjson t0 "$started" '
	[.[] | select(.Action == "run" and .Test != null and .Time != null)][0].Time as $t
	| if $t == null then "n/a"
	  else (try (($t | sub("\\.[0-9]+"; "") | fromdateiso8601) - $t0 | tostring + " s") catch "n/a") end'

printf 'time until the first test started (incl. build): %s\n' "$(cat "$work/first_event")"
echo "--- packages, in order of completion"
cat "$work/package_lines"
echo "--- packages, slowest first"
cat "$work/package_times"
echo "--- $top_slowest slowest top-level tests"
cat "$work/slowest_tests"
echo "--- skipped tests"
cat "$work/skipped_tests"

echo "--- failures"
cat "$work/failed_tests" "$work/failed_packages" "$work/build_failures" "$work/seeds"

# go list ./... names every package; each one must have ended in a package-level event.
if go list ./... >"$work/list" 2>"$work/list.err"; then
	listed=$(wc -l <"$work/list")
	listed=$((listed + 0))
	if [ "$listed" -ne "$p_seen" ] && [ "$status" -eq 0 ]; then
		fail_report "go list ./... has $listed package(s), the test events have $p_seen"
	fi
else
	cat "$work/list.err" >&2
	fail_report "go list ./... failed"
fi

echo "--- summary"
echo "tests (with subtests): pass $t_pass, fail $t_fail, skip $t_skip"
echo "packages: pass $p_pass, fail $p_fail, skip $p_skip (no test files), build failures $b_fail"

failure_seen=0
if [ "$t_fail" -ne 0 ] || [ "$p_fail" -ne 0 ] || [ "$b_fail" -ne 0 ]; then
	failure_seen=1
fi

if [ "$status" -ne 0 ]; then
	echo "result: FAIL (go test exited with $status)"
	exit "$status"
fi
if [ "$failure_seen" -ne 0 ]; then
	echo "result: FAIL (the events show a failure)"
	exit 1
fi
if [ "$report_error" -ne 0 ]; then
	echo "result: report error"
	exit 2
fi
echo "result: ok"
