#!/bin/sh
# Tests for release.sh (version, compose-version, created, verify, absent, push).
# docker and curl are stubs on PATH that record their arguments and standard input; git, jq, tar
# and cmp are the real ones. Every fixture lives in a temporary directory that this script creates
# and removes; release.sh runs there, because it reads deploy/compose.yaml, download/ and the git
# history from the working directory. No network, no real clock, no Docker.
#
#   sh scripts/ci/release-test.sh
#
# Needs git, jq, tar and cmp. Prints "ok <name>" or "FAIL <name>: <reason> (catches: <defect>)" per
# test, then the counts. Exit status: 0 if every test passed, 1 otherwise.
set -u

case $0 in
*/*) here=${0%/*} ;;
*) here=. ;;
esac
here=$(cd "$here" && pwd)
script=$here/release.sh
if [ ! -f "$script" ]; then
	echo "release.sh not found next to $0" >&2
	exit 1
fi
for tool in git jq tar cmp; do
	command -v "$tool" >/dev/null 2>&1 || {
		echo "$tool is needed to run these tests" >&2
		exit 1
	}
done

base=$(mktemp -d "${TMPDIR:-/tmp}/release-test.XXXXXX") || exit 1
cleanup() {
	status=$?
	[ -n "$base" ] && rm -rf "$base"
	exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

# --- stubs --------------------------------------------------------------------------------------
# Behaviour comes from files in $STUB_DIR; every call is recorded in $STUB_DIR/rec as N.argv (command
# name, then one argument per line) and N.stdin (only when curl reads a config with -K).
stubs=$base/stubs
mkdir -p "$stubs"

cat >"$stubs/docker" <<'STUB'
#!/bin/sh
d=${STUB_DIR:?}
mkdir -p "$d/rec"
n=$(cat "$d/rec/count" 2>/dev/null || echo 0)
n=$((n + 1))
echo "$n" >"$d/rec/count"
{
	echo docker
	for a in "$@"; do printf '%s\n' "$a"; done
} >"$d/rec/$n.argv"
case "$1 ${2:-}" in
"image inspect")
	[ ! -e "$d/inspect_fail" ] || exit 1
	key=$(printf '%s' "$4" | sed 's/.*Labels "\([^"]*\)".*/\1/')
	if [ -e "$d/labels/$key" ]; then printf '%s\n' "$(cat "$d/labels/$key")"; else echo; fi
	;;
"create "*)
	[ ! -e "$d/create_fail" ] || exit 1
	echo cid-1
	;;
"cp "*)
	[ ! -e "$d/cp_fail" ] || {
		echo "Error: no such path in the image" >&2
		exit 1
	}
	tar -cf - -C "$d/img" notices.txt
	;;
"rm "*) ;;
"push "*)
	cat "$d/push_out"
	exit "$(cat "$d/push_rc" 2>/dev/null || echo 0)"
	;;
*)
	echo "unexpected docker call: $*" >&2
	exit 99
	;;
esac
STUB

cat >"$stubs/curl" <<'STUB'
#!/bin/sh
d=${STUB_DIR:?}
mkdir -p "$d/rec"
n=$(cat "$d/rec/count" 2>/dev/null || echo 0)
n=$((n + 1))
echo "$n" >"$d/rec/count"
{
	echo curl
	for a in "$@"; do printf '%s\n' "$a"; done
} >"$d/rec/$n.argv"
reads_config=0
kind=other
for a in "$@"; do
	case $a in
	-K) reads_config=1 ;;
	-w) kind=code ;;
	-G) kind=token ;;
	esac
done
[ $reads_config = 0 ] || cat >"$d/rec/$n.stdin"
case $kind in
code)
	if [ -e "$d/registry_fail" ]; then
		printf 000
		exit 7
	fi
	printf '%s' "$(cat "$d/code")"
	;;
token)
	if [ -e "$d/token_fail" ]; then
		exit 22
	fi
	cat "$d/token_body"
	;;
*)
	echo "unexpected curl call: $*" >&2
	exit 99
	;;
esac
STUB
chmod +x "$stubs/docker" "$stubs/curl"

# --- environment of the tests ---------------------------------------------------------------------
orig_path=$PATH
HOME=$base
GIT_CONFIG_NOSYSTEM=1
GIT_AUTHOR_NAME=Tester
GIT_AUTHOR_EMAIL=tester@example.test
GIT_COMMITTER_NAME=Tester
GIT_COMMITTER_EMAIL=tester@example.test
# A zone that is not UTC: "created" must not depend on it.
TZ=EST5
LC_ALL=C
export HOME GIT_CONFIG_NOSYSTEM GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL TZ LC_ALL

image=docker.io/drmxxxxx/cucm-downloader
tab=$(printf '\t')
nl='
'
cr=$(printf '\r')
usage_text='usage: release.sh version|compose-version|created|verify|absent|push'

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

# T <name> <defect it catches> <function> [args]: runs one test in a fresh directory with a clean
# environment (none of the variables release.sh reads is inherited from the machine).
T() {
	t_name=$1
	t_defect=$2
	shift 2
	total=$((total + 1))
	case_n=$((case_n + 1))
	cdir=$base/c$case_n
	mkdir -p "$cdir/deploy" "$cdir/download" "$cdir/stub"
	unset IMAGE VERSION SHA CREATED DOCKERHUB_USERNAME DOCKERHUB_TOKEN
	PATH=$stubs:$orig_path
	STUB_DIR=$cdir/stub
	export PATH STUB_DIR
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

# run_rel <arguments>: runs release.sh in the fixture directory; stdin is empty.
run_rel() {
	(cd "$cdir" && sh "$script" "$@") </dev/null >"$cdir/out" 2>"$cdir/err"
	rc=$?
}

assert_rc() { assert_eq "exit status" "$1" "$rc"; }
assert_out() { assert_eq stdout "$1" "$(cat "$cdir/out")"; }
assert_err() { assert_eq stderr "$1" "$(cat "$cdir/err")"; }

# The last line of stderr: for failures where the message of git or jq comes first.
assert_err_last() { assert_eq "last line of stderr" "$1" "$(tail -n 1 "$cdir/err")"; }

# assert_failed <status> <stdout> <stderr>
assert_failed() {
	assert_rc "$1"
	assert_out "$2"
	assert_err "$3"
}

# --- helpers for the recorded calls ---------------------------------------------------------------
ncalls() { cat "$cdir/stub/rec/count" 2>/dev/null || echo 0; }

assert_calls() { assert_eq "number of docker and curl calls" "$1" "$(ncalls)"; }

# The arguments of call <n> on one line, separated by blanks.
call_line() { tr '\n' ' ' <"$cdir/stub/rec/$1.argv" | sed 's/ $//'; }

# The last argument of call <n>.
call_last_arg() { tail -n 1 "$cdir/stub/rec/$1.argv"; }

# True when call <n> has the argument <arg> on a line of its own.
call_has_arg() { grep -Fxq -- "$2" "$cdir/stub/rec/$1.argv"; }

# True when some call has exactly this command line.
some_call_is() {
	i=1
	while [ "$i" -le "$(ncalls)" ]; do
		[ "$(call_line "$i")" = "$1" ] && return 0
		i=$((i + 1))
	done
	return 1
}

# assert_secret_absent <value> <what>: neither the arguments of a call nor the output holds the value.
assert_secret_absent() {
	all_argv=$(cat "$cdir"/stub/rec/*.argv 2>/dev/null)
	case $all_argv in *"$1"*) fail "$2 is in the arguments of a call" ;; esac
	case $(cat "$cdir/out" "$cdir/err") in *"$1"*) fail "$2 is in the output" ;; esac
}

# --- version -------------------------------------------------------------------------------------
t_version_ok() {
	run_rel version "$1"
	assert_failed 0 "$2" ""
}

t_version_bad() {
	run_rel version "$1"
	assert_failed 1 "" 'tag is not v<semver>'
}

t_usage() {
	run_rel "$@"
	assert_failed 2 "" "$usage_text"
	assert_calls 0
}

# --- compose-version -----------------------------------------------------------------------------
# compose <image line>: a compose file with that line as the downloader image.
compose() {
	printf 'services:\n  downloader:\n%s\n    restart: unless-stopped\n' "$1" >"$cdir/deploy/compose.yaml"
}

# t_matches <image line> <version>: the version is accepted and the image is printed.
t_matches() {
	compose "$1"
	run_rel compose-version "$2"
	assert_failed 0 "$image:$2" ""
}

# t_names <image line> <version> <what the message says the file names>
t_names() {
	compose "$1"
	run_rel compose-version "$2"
	assert_failed 1 "" "deploy/compose.yaml names $3, the tag is $2"
}

t_matches_crlf() {
	printf 'services:\r\n  downloader:\r\n    image: %s:0.8.0\r\n' "$image" >"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.8.0
	assert_failed 0 "$image:0.8.0" ""
}

t_wrong_version_crlf() {
	printf 'services:\r\n  downloader:\r\n    image: %s:0.8.0\r\n' "$image" >"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.9.0
	assert_failed 1 "" 'deploy/compose.yaml names 0.8.0, the tag is 0.9.0'
}

t_missing_file() {
	rmdir "$cdir/deploy"
	run_rel compose-version 0.8.0
	assert_failed 1 "" 'cannot read deploy/compose.yaml'
}

t_no_image_line() {
	printf 'services:\n  downloader:\n    restart: unless-stopped\n' >"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.8.0
	assert_failed 1 "" 'deploy/compose.yaml names no or several image lines, the tag is 0.8.0'
}

t_empty_file() {
	: >"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.8.0
	assert_failed 1 "" 'deploy/compose.yaml names no or several image lines, the tag is 0.8.0'
}

t_two_identical_image_lines() {
	printf 'services:\n  a:\n    image: %s:0.8.0\n  b:\n    image: %s:0.8.0\n' "$image" "$image" \
		>"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.8.0
	assert_failed 1 "" 'deploy/compose.yaml names no or several image lines, the tag is 0.8.0'
}

t_two_different_image_lines() {
	printf 'services:\n  a:\n    image: %s:0.8.0\n  b:\n    image: %s:0.9.0\n' "$image" "$image" \
		>"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.8.0
	assert_failed 1 "" 'deploy/compose.yaml names no or several image lines, the tag is 0.8.0'
}

t_comment_line_is_not_an_image_line() {
	printf 'services:\n  downloader:\n    # image: %s:0.7.0\n    image: %s:0.8.0\n' "$image" "$image" \
		>"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.8.0
	assert_failed 0 "$image:0.8.0" ""
}

t_only_a_comment_line() {
	printf 'services:\n  downloader:\n    # image: %s:0.8.0\n' "$image" >"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.8.0
	assert_failed 1 "" 'deploy/compose.yaml names no or several image lines, the tag is 0.8.0'
}

t_other_service_image_ignored() {
	printf 'services:\n  helper:\n    image: docker.io/other/tool:1.2.3\n  downloader:\n    image: %s:0.8.0\n' "$image" \
		>"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.8.0
	assert_failed 0 "$image:0.8.0" ""
}

t_tab_indent_and_trailing_blanks_accepted() {
	printf 'services:\n\tdownloader:\n\t\timage:  %s:0.8.0 %s\n' "$image" "$tab" >"$cdir/deploy/compose.yaml"
	run_rel compose-version 0.8.0
	assert_failed 0 "$image:0.8.0" ""
}

# t_compose_usage <arguments>: a usable version is missing or not one argument; the compose file is fine.
t_compose_usage() {
	compose "    image: $image:0.8.0"
	run_rel compose-version "$@"
	assert_failed 2 "" "$usage_text"
}

# --- created -------------------------------------------------------------------------------------
# commit_at <committer date> [author date]: a repository in the fixture directory with one commit.
commit_at() {
	(
		cd "$cdir" || exit 1
		git init -q . 2>/dev/null
		GIT_COMMITTER_DATE=$1 GIT_AUTHOR_DATE=${2:-$1} git commit -q --allow-empty -m first
	) || fail "cannot build the repository"
}

t_created() {
	commit_at "$1" "${3:-$1}"
	run_rel created HEAD
	assert_failed 0 "$2" ""
}

t_created_by_hash() {
	commit_at '2026-03-04T05:06:07+02:00'
	run_rel created "$(cd "$cdir" && git rev-parse HEAD)"
	assert_failed 0 '2026-03-04T03:06:07Z' ""
}

t_created_unknown_commit() {
	commit_at '2026-03-04T05:06:07+02:00'
	run_rel created nosuchrevision
	assert_failed 1 "" 'unknown commit nosuchrevision'
}

t_created_tree_is_not_a_commit() {
	commit_at '2026-03-04T05:06:07+02:00'
	run_rel created 'HEAD^{tree}'
	assert_rc 1
	assert_out ""
	assert_err_last 'unknown commit HEAD^{tree}'
}

t_created_empty_argument() {
	commit_at '2026-03-04T05:06:07+02:00'
	run_rel created ''
	assert_rc 1
	assert_out ""
}

t_created_outside_repository() {
	run_rel created HEAD
	assert_rc 1
	assert_out ""
	assert_err_last 'unknown commit HEAD'
}

t_created_usage() {
	commit_at '2026-03-04T05:06:07+02:00'
	run_rel created "$@"
	assert_failed 2 "" "$usage_text"
}

# --- drift between release.sh and download/Dockerfile ----------------------------------------------
repo_root=$(cd "$here/../.." && pwd)
dockerfile=$repo_root/download/Dockerfile

# release_constant <name>: the value of the NAME=value line of release.sh, single quotes removed.
release_constant() {
	sed -n "s/^$1=//p" "$script" | sed "s/^'\\(.*\\)'\$/\\1/"
}

# dockerfile_label <key>: the value of every LABEL key="value" line after the last FROM, one per line.
dockerfile_label() {
	tr -d '\r' <"$dockerfile" | awk '/^FROM /{n=0; next} {n++; l[n]=$0} END{for(i=1;i<=n;i++) print l[i]}' |
		sed -n "s/^LABEL $1=\"\\(.*\\)\"\$/\\1/p"
}

# check_label_pair <constant> <label key>: both found exactly once, and equal.
check_label_pair() {
	cl_consts=$(sed -n "s/^$1=.*/x/p" "$script" | wc -l | tr -d ' ')
	cl_labels=$(dockerfile_label "$2" | wc -l | tr -d ' ')
	assert_eq "$1 lines in release.sh" 1 "$cl_consts"
	assert_eq "$2 labels after the last FROM in the Dockerfile" 1 "$cl_labels"
	if [ "$cl_consts" = 1 ] && [ "$cl_labels" = 1 ]; then
		assert_eq "$1 against the Dockerfile label $2" "$(dockerfile_label "$2")" "$(release_constant "$1")"
	fi
}

t_release_constants_match_dockerfile_labels() {
	check_label_pair LABEL_BUFFER_CONTRACT buffer-contract
	check_label_pair LABEL_LICENSES org.opencontainers.image.licenses
	check_label_pair LABEL_SOURCE org.opencontainers.image.source
	check_label_pair LABEL_TITLE org.opencontainers.image.title
	check_label_pair LABEL_URL org.opencontainers.image.url
	check_label_pair LABEL_DOCUMENTATION org.opencontainers.image.documentation
}

# --- verify --------------------------------------------------------------------------------------
label_keys='org.opencontainers.image.version org.opencontainers.image.revision org.opencontainers.image.created org.opencontainers.image.licenses org.opencontainers.image.source org.opencontainers.image.title org.opencontainers.image.url org.opencontainers.image.documentation buffer-contract'

# The value verify must find for a label: the environment for the first three, constants for the rest.
label_value() {
	case $1 in
	org.opencontainers.image.version) printf '%s' "$VERSION" ;;
	org.opencontainers.image.revision) printf '%s' "$SHA" ;;
	org.opencontainers.image.created) printf '%s' "$CREATED" ;;
	org.opencontainers.image.licenses) printf 'Apache-2.0' ;;
	org.opencontainers.image.source) printf 'https://github.com/DrMxxxxx/cucm-downloader' ;;
	org.opencontainers.image.title) printf 'cucm-downloader' ;;
	org.opencontainers.image.url) printf 'https://github.com/DrMxxxxx/cucm-downloader' ;;
	org.opencontainers.image.documentation) printf 'https://github.com/DrMxxxxx/cucm-downloader/blob/main/download/README.md' ;;
	buffer-contract) release_constant LABEL_BUFFER_CONTRACT ;;
	esac
}

# vfix: an image whose labels and notices file are all right, and the matching environment.
vfix() {
	IMAGE=img.example.test/cucm-downloader:1.2.3
	VERSION=1.2.3
	SHA=0123456789abcdef0123456789abcdef01234567
	CREATED=2026-03-04T03:06:07Z
	export IMAGE VERSION SHA CREATED
	mkdir -p "$cdir/stub/labels" "$cdir/stub/img"
	for k in $label_keys; do
		label_value "$k" >"$cdir/stub/labels/$k"
	done
	printf 'notices line 1\nnotices line 2\n' >"$cdir/download/THIRD_PARTY_NOTICES.txt"
	printf 'notices line 1\nnotices line 2\n' >"$cdir/stub/img/notices.txt"
}

# ok_lines [skipped label]: the stdout of verify for the labels that are right.
ok_lines() {
	for k in $label_keys; do
		[ "$k" = "${1:-}" ] || echo "label $k: ok"
	done
}

failure_line() { printf 'the image %s does not match the release: not pushed' "$IMAGE"; }

t_verify_ok() {
	vfix
	run_rel verify
	assert_failed 0 "$(ok_lines)${nl}notices file: ok${nl}image $IMAGE verified" ""
	some_call_is "docker create $IMAGE" || fail "no docker create of the image"
	some_call_is 'docker cp cid-1:/usr/share/doc/cucm-downloader/THIRD_PARTY_NOTICES.txt -' || fail "the notices file is not copied from the container"
	some_call_is 'docker rm -f cid-1' || fail "the container is not removed"
	assert_calls 12
	# One inspect call per label, each on the image: nine calls, each ending in the image name.
	n=0
	i=1
	while [ "$i" -le 12 ]; do
		if [ "$(sed -n 2,3p "$cdir/stub/rec/$i.argv" | tr '\n' ' ')" = 'image inspect ' ]; then
			n=$((n + 1))
			assert_eq "image of inspect call $i" "$IMAGE" "$(call_last_arg "$i")"
		fi
		i=$((i + 1))
	done
	assert_eq "number of inspect calls" 9 "$n"
}

# t_verify_label <label> <found value, or - for no label>
t_verify_label() {
	vfix
	if [ "$2" = - ]; then
		rm "$cdir/stub/labels/$1"
		found=
	else
		printf '%s' "$2" >"$cdir/stub/labels/$1"
		found=$2
	fi
	run_rel verify
	assert_failed 1 "$(ok_lines "$1")${nl}notices file: ok" "label $1: expected \"$(label_value "$1")\", found \"$found\"$nl$(failure_line)"
	some_call_is 'docker rm -f cid-1' || fail "the container is not removed after a failure"
}

t_verify_notices_differ() {
	vfix
	printf 'notices line 1\nnotices line 3\n' >"$cdir/stub/img/notices.txt"
	run_rel verify
	assert_failed 1 "$(ok_lines)" "notices file in the image differs from download/THIRD_PARTY_NOTICES.txt$nl$(failure_line)"
	some_call_is 'docker rm -f cid-1' || fail "the container is not removed after a failure"
}

t_verify_notices_missing_final_newline() {
	vfix
	printf 'notices line 1\nnotices line 2' >"$cdir/stub/img/notices.txt"
	run_rel verify
	assert_failed 1 "$(ok_lines)" "notices file in the image differs from download/THIRD_PARTY_NOTICES.txt$nl$(failure_line)"
}

t_verify_notices_copy_fails() {
	vfix
	: >"$cdir/stub/cp_fail"
	run_rel verify
	assert_failed 1 "$(ok_lines)" "notices file /usr/share/doc/cucm-downloader/THIRD_PARTY_NOTICES.txt is missing or unreadable in the image: Error: no such path in the image$nl$(failure_line)"
	some_call_is 'docker rm -f cid-1' || fail "the container is not removed after a failure"
}

t_verify_labels_and_notices_both_reported() {
	vfix
	printf 'wrong' >"$cdir/stub/labels/buffer-contract"
	: >"$cdir/stub/cp_fail"
	run_rel verify
	assert_rc 1
	case $(cat "$cdir/err") in
	*"label buffer-contract: expected \"$(release_constant LABEL_BUFFER_CONTRACT)\", found \"wrong\""*'is missing or unreadable'*) ;;
	*) fail "stderr does not report both problems: $(cat "$cdir/err")" ;;
	esac
}

t_verify_inspect_fails() {
	vfix
	: >"$cdir/stub/inspect_fail"
	run_rel verify
	assert_failed 1 "" "cannot inspect $IMAGE"
}

t_verify_create_fails() {
	vfix
	: >"$cdir/stub/create_fail"
	run_rel verify
	assert_failed 1 "$(ok_lines)" "cannot create a container from $IMAGE"
	some_call_is 'docker rm -f cid-1' && fail "a container that was never created is removed"
}

# t_verify_missing_env <variable>: no default for an unset variable. The failed parameter expansion
# ends the shell with status 2 (dash and busybox ash alike) and a message.
t_verify_missing_env() {
	vfix
	unset "$1"
	run_rel verify
	assert_rc 2
	assert_out ""
	assert_calls 0
	[ -s "$cdir/err" ] || fail "no message on stderr"
}

t_verify_empty_env() {
	vfix
	eval "$1="
	export "${1?}"
	run_rel verify
	assert_rc 2
	assert_out ""
	assert_calls 0
}

# --- absent --------------------------------------------------------------------------------------
hub_user=hubuser
hub_password='pw-example-456'
hub_token='bearer-example-789'
hub_image=$image:0.8.0
accept='application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json'

# hub <registry status>: credentials in the environment, a token answer and the registry status.
hub() {
	DOCKERHUB_USERNAME=$hub_user
	DOCKERHUB_TOKEN=$hub_password
	export DOCKERHUB_USERNAME DOCKERHUB_TOKEN
	printf '{"token":"%s"}' "$hub_token" >"$cdir/stub/token_body"
	printf '%s' "$1" >"$cdir/stub/code"
}

# t_absent_status <status> <exit status> <stdout> <stderr>
t_absent_status() {
	hub "$1"
	run_rel absent "$hub_image"
	assert_failed "$2" "$3" "$4"
	assert_calls 2
	assert_secret_absent "$hub_password" "the password"
	assert_secret_absent "$hub_token" "the registry token"
}

t_absent_unexpected_status() {
	t_absent_status "$1" 1 "" "unexpected answer $1 from https://registry-1.docker.io/v2/drmxxxxx/cucm-downloader/manifests/0.8.0 (authenticated)"
}

t_absent_404_requests() {
	hub 404
	run_rel absent "$hub_image"
	assert_failed 0 "$hub_image is not on Docker Hub yet" ""
	assert_eq "token request" 'curl -sS -f -m 30 -K - -G https://auth.docker.io/token --data-urlencode service=registry.docker.io --data-urlencode scope=repository:drmxxxxx/cucm-downloader:pull' "$(call_line 1)"
	assert_eq "token request config on stdin" "user = \"$hub_user:$hub_password\"" "$(cat "$cdir/stub/rec/1.stdin")"
	assert_eq "registry request URL" 'https://registry-1.docker.io/v2/drmxxxxx/cucm-downloader/manifests/0.8.0' "$(call_last_arg 2)"
	call_has_arg 2 -I || fail "the registry request is not a HEAD request"
	call_has_arg 2 "Accept: $accept" || fail "the registry request has no Accept header of the manifest types"
	assert_eq "registry request config on stdin" "header = \"Authorization: Bearer $hub_token\"" "$(cat "$cdir/stub/rec/2.stdin")"
	assert_secret_absent "$hub_password" "the password"
	assert_secret_absent "$hub_token" "the registry token"
}

t_absent_access_token_key() {
	hub 404
	printf '{"access_token":"%s"}' "$hub_token" >"$cdir/stub/token_body"
	run_rel absent "$hub_image"
	assert_failed 0 "$hub_image is not on Docker Hub yet" ""
	assert_eq "registry request config on stdin" "header = \"Authorization: Bearer $hub_token\"" "$(cat "$cdir/stub/rec/2.stdin")"
}

t_absent_token_key_wins() {
	hub 404
	printf '{"token":"%s","access_token":"other-value"}' "$hub_token" >"$cdir/stub/token_body"
	run_rel absent "$hub_image"
	assert_failed 0 "$hub_image is not on Docker Hub yet" ""
	assert_eq "registry request config on stdin" "header = \"Authorization: Bearer $hub_token\"" "$(cat "$cdir/stub/rec/2.stdin")"
}

t_absent_quotes_in_credentials() {
	hub 404
	DOCKERHUB_TOKEN='p"w\x'
	printf '{"token":"a\\"b"}' >"$cdir/stub/token_body"
	run_rel absent "$hub_image"
	assert_failed 0 "$hub_image is not on Docker Hub yet" ""
	assert_eq "token config on stdin" 'user = "hubuser:p\"w\\x"' "$(cat "$cdir/stub/rec/1.stdin")"
	assert_eq "registry config on stdin" 'header = "Authorization: Bearer a\"b"' "$(cat "$cdir/stub/rec/2.stdin")"
}

t_absent_token_curl_fails() {
	hub 404
	: >"$cdir/stub/token_fail"
	run_rel absent "$hub_image"
	assert_failed 1 "" 'no token from https://auth.docker.io/token'
	assert_calls 1
	assert_secret_absent "$hub_password" "the password"
}

t_absent_registry_curl_fails() {
	hub 404
	: >"$cdir/stub/registry_fail"
	run_rel absent "$hub_image"
	assert_failed 1 "" 'registry not reachable: https://registry-1.docker.io/v2/drmxxxxx/cucm-downloader/manifests/0.8.0'
	assert_calls 2
}

# t_absent_token_answer <body> <message>: the answer of the token endpoint has no usable token.
t_absent_token_answer() {
	hub 404
	printf '%s' "$1" >"$cdir/stub/token_body"
	run_rel absent "$hub_image"
	assert_failed 1 "" "$2"
	assert_calls 1
}

# jq prints its own parse error first; the message of release.sh is the last line.
t_absent_non_json_answer() {
	hub 404
	printf 'not json' >"$cdir/stub/token_body"
	run_rel absent "$hub_image"
	assert_rc 1
	assert_out ""
	assert_err_last 'cannot read the token answer of https://auth.docker.io/token as JSON'
	assert_calls 1
}

# t_absent_bad_image <image>: refused before any request.
t_absent_bad_image() {
	hub 404
	run_rel absent "$1"
	assert_failed 1 "" 'not a docker.io image of the form docker.io/<namespace>/<name>:<x.y.z>'
	assert_calls 0
}

# t_absent_credentials <username> <token>: an empty or unset credential is refused before any request.
t_absent_credentials() {
	hub 404
	if [ "$1" = unset ]; then unset DOCKERHUB_USERNAME; else DOCKERHUB_USERNAME=$1; fi
	if [ "$2" = unset ]; then unset DOCKERHUB_TOKEN; else DOCKERHUB_TOKEN=$2; fi
	run_rel absent "$hub_image"
	assert_failed 1 "" 'DOCKERHUB_USERNAME and DOCKERHUB_TOKEN must be set'
	assert_calls 0
}

# t_absent_line_break <username> <token>: a CR or LF would start a new line in the curl config.
# The value carries the word LEAK; it must not be printed, and no request is made.
t_absent_line_break_in() {
	hub 404
	DOCKERHUB_USERNAME=$1
	DOCKERHUB_TOKEN=$2
	run_rel absent "$hub_image"
	assert_failed 1 "" "$3 contains a line break"
	assert_calls 0
	assert_secret_absent LEAK "the value with the line break"
}

t_absent_line_break_in_answer() {
	hub 404
	printf '{"token":"%s"}' "$1" >"$cdir/stub/token_body"
	run_rel absent "$hub_image"
	assert_failed 1 "" 'the token from https://auth.docker.io/token contains a line break'
	assert_calls 1
	assert_secret_absent LEAK "the token with the line break"
}

# --- push ----------------------------------------------------------------------------------------
digest_a=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
digest_b=fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210

push_log="The push refers to repository [docker.io/drmxxxxx/cucm-downloader]
5f70bf18a086: Pushed
0.8.0: digest: sha256:$digest_a size: 1570"

t_push_ok() {
	printf '%s\n' "$push_log" >"$cdir/stub/push_out"
	run_rel push "$1"
	assert_failed 0 "$2@sha256:$digest_a" "$push_log"
	assert_calls 1
	assert_eq "docker call" "docker push $1" "$(call_line 1)"
}

t_push_last_digest_wins() {
	printf '%s\n%s\n' "0.8.0: digest: sha256:$digest_a size: 1570" "0.8.0: digest: sha256:$digest_b size: 1570" >"$cdir/stub/push_out"
	run_rel push "$image:0.8.0"
	assert_rc 0
	assert_out "$image@sha256:$digest_b"
}

t_push_fails() {
	printf '%s\n' 'denied: requested access to the resource is denied' >"$cdir/stub/push_out"
	echo 1 >"$cdir/stub/push_rc"
	run_rel push "$image:0.8.0"
	assert_failed 1 "" "denied: requested access to the resource is denied${nl}push failed"
}

t_push_fails_with_digest_in_output() {
	printf '%s\n' "0.8.0: digest: sha256:$digest_a size: 1570" >"$cdir/stub/push_out"
	echo 1 >"$cdir/stub/push_rc"
	run_rel push "$image:0.8.0"
	assert_failed 1 "" "0.8.0: digest: sha256:$digest_a size: 1570${nl}push failed"
}

# t_push_no_digest <docker output>
t_push_no_digest() {
	printf '%s\n' "$1" >"$cdir/stub/push_out"
	run_rel push "$image:0.8.0"
	assert_failed 1 "" "$1${nl}no digest in the output of docker push"
}

t_push_no_tag() {
	run_rel push "$1"
	assert_failed 1 "" "$1 has no tag"
	assert_calls 0
}

t_push_usage() {
	run_rel push "$@"
	assert_failed 2 "" "$usage_text"
	assert_calls 0
}

# --- the tests -----------------------------------------------------------------------------------
# version
T version_accepts_semver_tag "a valid tag refused" t_version_ok v1.2.3 1.2.3
T version_accepts_zero_version "zero components refused" t_version_ok v0.0.0 0.0.0
T version_accepts_multi_digit_parts "single digit parts only" t_version_ok v10.200.3000 10.200.3000
T version_without_v_fails "a tag without the v accepted" t_version_bad 1.2.3
T version_two_parts_fails "v1.2 accepted" t_version_bad v1.2
T version_four_parts_fails "v1.2.3.4 accepted" t_version_bad v1.2.3.4
T version_prerelease_fails "v1.2.3-rc1 accepted" t_version_bad v1.2.3-rc1
T version_upper_case_v_fails "V1.2.3 accepted" t_version_bad V1.2.3
T version_letters_fail "non-numeric parts accepted" t_version_bad va.b.c
T version_empty_part_fails "v1..3 accepted" t_version_bad v1..3
T version_trailing_blank_fails "a trailing blank accepted" t_version_bad 'v1.2.3 '
T version_embedded_newline_fails "line-by-line grep passes a value with a newline" t_version_bad "v1.2.3${nl}x"
T version_trailing_newline_fails "a trailing newline accepted" t_version_bad "v1.2.3${nl}"
T version_newline_before_tag_fails "a valid line after another line accepted" t_version_bad "x${nl}v1.2.3"
T version_empty_fails "empty tag accepted" t_version_bad ''
T version_leading_dash_fails_as_bad_tag "an option-like tag treated as an option" t_version_bad -x
T version_without_argument_is_usage "missing tag accepted" t_usage version
T version_two_arguments_is_usage "second argument ignored" t_usage version v1.2.3 v1.2.4

# usage
T no_subcommand_is_usage "no subcommand accepted" t_usage
T empty_subcommand_is_usage "empty subcommand accepted" t_usage ''
T unknown_subcommand_is_usage "unknown subcommand accepted" t_usage frobnicate
T old_tag_subcommand_is_usage "a subcommand of the private script still accepted" t_usage tag

# compose-version
T compose_version_matching_version_passes "matching version refused" t_matches "    image: $image:0.8.0" 0.8.0
T compose_version_prints_the_image "the image reference not printed" t_matches "    image: $image:1.10.2" 1.10.2
T compose_version_matching_with_trailing_space_passes "trailing blanks make the line not match" t_matches "    image: $image:0.8.0   " 0.8.0
T compose_version_without_indent_passes "indentation required" t_matches "image: $image:0.8.0" 0.8.0
T compose_version_with_tab_indent_and_blanks_passes "tabs or extra blanks after image: refused" t_tab_indent_and_trailing_blanks_accepted
T compose_version_with_crlf_passes "carriage return kept in the found version" t_matches_crlf
T compose_version_ignores_commented_image_line "a commented image line counted as a second image" t_comment_line_is_not_an_image_line
T compose_version_ignores_other_images "an image of another service or repository counted" t_other_service_image_ignored

T compose_version_wrong_version_fails "mismatch accepted" t_names "    image: $image:0.8.0" 0.9.0 0.8.0
T compose_version_older_tag_fails "any version accepted when the file is newer" t_names "    image: $image:0.9.0" 0.8.0 0.9.0
T compose_version_prefix_of_found_fails "prefix compare: 0.8 accepted for 0.8.0" t_names "    image: $image:0.8.0" 0.8 0.8.0
T compose_version_extension_of_found_fails "prefix compare: 0.8.0.1 accepted for 0.8.0" t_names "    image: $image:0.8.0" 0.8.0.1 0.8.0
T compose_version_tag_with_v_fails "the v of a git tag accepted as part of the image tag" t_names "    image: $image:0.8.0" v0.8.0 0.8.0
T compose_version_is_compared_literally "the version is used as a glob or regular expression" t_names "    image: $image:0.8.0" '0.8.*' 0.8.0
T compose_version_dot_is_not_a_wildcard "dot in the version matches any character" t_names "    image: $image:0x8x0" 0.8.0 0x8x0
T compose_version_digest_suffix_fails "tag followed by a digest accepted as the plain tag" t_names "    image: $image:0.8.0@sha256:0000" 0.8.0 '0.8.0@sha256:0000'
T compose_version_latest_fails "latest accepted" t_names "    image: $image:latest" 0.8.0 latest
T compose_version_quoted_value_fails "quoted value accepted" t_names "    image: \"$image:0.8.0\"" 0.8.0 'no or several image lines'
T compose_version_other_repository_fails "an image of another repository accepted" t_names "    image: docker.io/other/cucm-downloader:0.8.0" 0.8.0 'no or several image lines'
T compose_version_longer_image_name_fails "image name matched as a prefix" t_names "    image: $image-extra:0.8.0" 0.8.0 'no or several image lines'
T compose_version_without_tag_fails "image without a tag accepted" t_names "    image: $image" 0.8.0 'no or several image lines'
T compose_version_wrong_crlf_fails "carriage return hides the found version in the message" t_wrong_version_crlf
T compose_version_no_image_line_fails "no image line passes with a valid version" t_no_image_line
T compose_version_empty_file_fails "empty file passes" t_empty_file
T compose_version_two_equal_image_lines_fail "two lines for the same version accepted" t_two_identical_image_lines
T compose_version_two_different_image_lines_fail "first or last of several lines taken" t_two_different_image_lines
T compose_version_only_comment_fails "a comment taken as the image line" t_only_a_comment_line
T compose_version_missing_file_fails "missing compose file passes or crashes without a message" t_missing_file
T compose_version_without_argument_is_usage "missing version accepted" t_compose_usage
T compose_version_empty_argument_is_usage "empty version accepted: an empty version matches no image line, but must be usage" t_compose_usage ''
T compose_version_option_like_argument_is_usage "an option-like version used as a value" t_compose_usage -x
T compose_version_two_arguments_is_usage "second argument ignored" t_compose_usage 0.8.0 0.9.0

# created
T created_converts_to_utc "a local time or the offset of the commit printed as Z" t_created '2026-03-04T05:06:07+02:00' '2026-03-04T03:06:07Z'
T created_uses_the_committer_time "the author time printed" t_created '2026-03-04T05:06:07+02:00' '2026-03-04T03:06:07Z' '2020-01-01T00:00:00+00:00'
T created_crosses_the_year_boundary "the date part not converted with the time" t_created '2026-12-31T23:30:00-05:00' '2027-01-01T04:30:00Z'
T created_epoch_start "time zero refused" t_created '1970-01-01T00:00:00+00:00' '1970-01-01T00:00:00Z'
T created_accepts_a_hash "only symbolic names accepted" t_created_by_hash
T created_unknown_commit_fails "an unknown commit prints a date" t_created_unknown_commit
T created_tree_fails "a tree accepted as a commit" t_created_tree_is_not_a_commit
T created_empty_argument_fails "an empty commit name taken as HEAD" t_created_empty_argument
T created_outside_repository_fails "no repository gives a date" t_created_outside_repository
T created_without_argument_is_usage "missing commit accepted" t_created_usage
T created_option_like_argument_is_usage "an option passed on to git" t_created_usage -x
T created_two_arguments_is_usage "second argument ignored" t_created_usage HEAD HEAD

# verify
T release_constants_match_dockerfile_labels "a LABEL_* constant of release.sh left behind when the Dockerfile label changes (buffer-contract 6 against 5), or a parse that finds nothing" t_release_constants_match_dockerfile_labels
T verify_all_right_passes "a correct image refused, or a call missing" t_verify_ok
for label in $label_keys; do
	T "verify_wrong_${label##*.}_fails" "label $label not compared" t_verify_label "$label" 'wrong'
	T "verify_missing_${label##*.}_fails" "an absent label $label passes" t_verify_label "$label" -
done
T verify_notices_differ_fails "a different notices file accepted" t_verify_notices_differ
T verify_notices_without_final_newline_fails "the notices file compared loosely" t_verify_notices_missing_final_newline
T verify_notices_copy_fails_fails "a failing docker cp ignored" t_verify_notices_copy_fails
T verify_reports_labels_and_notices_together "the first failure hides the others" t_verify_labels_and_notices_both_reported
T verify_inspect_fails_fails "a failing docker inspect read as an empty label" t_verify_inspect_fails
T verify_create_fails_fails "a failing docker create ignored" t_verify_create_fails
for variable in IMAGE VERSION SHA CREATED; do
	T "verify_without_${variable}_fails" "a missing $variable accepted" t_verify_missing_env "$variable"
	T "verify_empty_${variable}_fails" "an empty $variable accepted" t_verify_empty_env "$variable"
done
T verify_with_argument_is_usage "an argument accepted" t_usage verify extra

# absent
T absent_404_passes_and_requests_are_exact "wrong URL, flags, headers or config of the two requests" t_absent_404_requests
T absent_404_passes "a missing version refused" t_absent_status 404 0 "$hub_image is not on Docker Hub yet" ""
T absent_200_fails "an existing version accepted" t_absent_status 200 1 "" "$hub_image is already on Docker Hub: versions are never overwritten"
T absent_401_fails "401 treated as free" t_absent_unexpected_status 401
T absent_403_fails "403 treated as free" t_absent_unexpected_status 403
T absent_429_fails "429 treated as free" t_absent_unexpected_status 429
T absent_500_fails "500 treated as free" t_absent_unexpected_status 500
T absent_301_fails "a redirect treated as free" t_absent_unexpected_status 301
T absent_204_fails "a 2xx other than 200 treated as free" t_absent_unexpected_status 204
T absent_404_with_suffix_fails "the status matched as a prefix" t_absent_unexpected_status '4040'
T absent_reads_access_token_key "the access_token key ignored" t_absent_access_token_key
T absent_prefers_token_key "access_token preferred over token" t_absent_token_key_wins
T absent_escapes_quotes_in_config "a quote or backslash breaks out of the curl config value" t_absent_quotes_in_credentials
T absent_token_curl_fails_fails "the status of the token request ignored" t_absent_token_curl_fails
T absent_registry_curl_fails_fails "the status of the registry request ignored" t_absent_registry_curl_fails
T absent_empty_token_fails "an empty token used" t_absent_token_answer '{"token":""}' 'no token in the answer of https://auth.docker.io/token'
T absent_null_token_fails "a null token used" t_absent_token_answer '{"token":null}' 'no token in the answer of https://auth.docker.io/token'
T absent_missing_token_fails "an answer without a token used" t_absent_token_answer '{}' 'no token in the answer of https://auth.docker.io/token'
T absent_empty_answer_fails "an empty answer used" t_absent_token_answer '' 'no token in the answer of https://auth.docker.io/token'
T absent_non_json_answer_fails "an answer that is not JSON used" t_absent_non_json_answer
T absent_latest_tag_fails "the latest tag accepted" t_absent_bad_image "$image:latest"
T absent_other_registry_fails "another registry accepted" t_absent_bad_image ghcr.io/drmxxxxx/cucm-downloader:0.8.0
T absent_without_registry_prefix_fails "a name without docker.io accepted" t_absent_bad_image drmxxxxx/cucm-downloader:0.8.0
T absent_two_part_version_fails "a tag that is not x.y.z accepted" t_absent_bad_image "$image:0.8"
T absent_prerelease_tag_fails "a prerelease tag accepted" t_absent_bad_image "$image:0.8.0-rc1"
T absent_without_tag_fails "an image without a tag accepted" t_absent_bad_image "$image"
T absent_upper_case_namespace_fails "an upper case name accepted" t_absent_bad_image docker.io/DrMxxxxx/cucm-downloader:0.8.0
T absent_extra_path_fails "a deeper path accepted" t_absent_bad_image docker.io/drmxxxxx/cucm/downloader:0.8.0
T absent_without_namespace_fails "an image without a namespace accepted" t_absent_bad_image docker.io/cucm-downloader:0.8.0
T absent_trailing_text_fails "text after the tag accepted" t_absent_bad_image "$image:0.8.0;x"
T absent_newline_in_image_fails "line-by-line grep passes an image with a newline" t_absent_bad_image "$image:0.8.0${nl}x"
T absent_newline_before_image_fails "a valid line after another line accepted" t_absent_bad_image "x${nl}$image:0.8.0"
T absent_empty_username_fails "an empty username accepted" t_absent_credentials '' "$hub_password"
T absent_empty_token_variable_fails "an empty token accepted" t_absent_credentials "$hub_user" ''
T absent_both_credentials_empty_fail "empty credentials accepted" t_absent_credentials '' ''
T absent_unset_username_fails "an unset username accepted" t_absent_credentials unset "$hub_password"
T absent_unset_token_variable_fails "an unset token accepted" t_absent_credentials "$hub_user" unset
T absent_lf_in_username_fails "a line feed in the username injects a config line" t_absent_line_break_in "hub${nl}LEAK" "$hub_password" DOCKERHUB_USERNAME
T absent_cr_in_username_fails "a carriage return in the username injects a config line" t_absent_line_break_in "hub${cr}LEAK" "$hub_password" DOCKERHUB_USERNAME
T absent_trailing_lf_in_username_fails "a trailing line feed in the username accepted" t_absent_line_break_in "hubLEAK${nl}" "$hub_password" DOCKERHUB_USERNAME
T absent_lf_in_password_fails "a line feed in the token injects a config line" t_absent_line_break_in "$hub_user" "pwLEAK${nl}x" DOCKERHUB_TOKEN
T absent_cr_in_password_fails "a carriage return in the token injects a config line" t_absent_line_break_in "$hub_user" "pwLEAK${cr}x" DOCKERHUB_TOKEN
T absent_trailing_cr_in_password_fails "a trailing carriage return in the token accepted" t_absent_line_break_in "$hub_user" "pwLEAK${cr}" DOCKERHUB_TOKEN
T absent_lf_in_answer_token_fails "a line feed in the returned token injects a header line" t_absent_line_break_in_answer 'tokLEAK\nx'
T absent_cr_in_answer_token_fails "a carriage return in the returned token injects a header line" t_absent_line_break_in_answer 'tokLEAK\rx'
T absent_without_argument_is_usage "missing image accepted" t_usage absent
T absent_option_like_argument_is_usage "an option-like image accepted" t_usage absent -x
T absent_two_arguments_is_usage "second argument ignored" t_usage absent "$hub_image" "$hub_image"

# push
T push_prints_the_digest_reference "no digest reference, or the tag kept" t_push_ok "$image:0.8.0" "$image"
T push_keeps_a_registry_port "the port taken for the tag" t_push_ok example.test:5000/team/app:0.8.0 example.test:5000/team/app
T push_last_digest_wins "the first of several digests taken" t_push_last_digest_wins
T push_failure_fails "a failed push passes" t_push_fails
T push_failure_with_digest_in_output_fails "a digest in the output of a failed push used" t_push_fails_with_digest_in_output
T push_without_digest_fails "success without a digest accepted" t_push_no_digest 'The push refers to repository [docker.io/drmxxxxx/cucm-downloader]'
T push_short_digest_fails "a digest with 63 hex digits accepted" t_push_no_digest "0.8.0: digest: sha256:$(printf '%s' "$digest_a" | cut -c2-) size: 1"
T push_upper_case_digest_fails "a digest in upper case accepted" t_push_no_digest "0.8.0: digest: sha256:$(printf '%s' "$digest_a" | tr a-f A-F) size: 1"
T push_image_without_tag_fails "an image without a tag pushed" t_push_no_tag "$image"
T push_registry_port_without_tag_fails "the port taken for a tag" t_push_no_tag example.test:5000/app
T push_empty_image_fails "an empty image pushed" t_push_no_tag ''
T push_without_argument_is_usage "missing image accepted" t_push_usage
T push_option_like_argument_is_usage "an option passed on to docker" t_push_usage -x
T push_two_arguments_is_usage "second argument ignored" t_push_usage "$image:0.8.0" "$image:0.9.0"

echo "$total tests run, $passed passed, $failed failed"
[ "$failed" -eq 0 ]
