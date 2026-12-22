#!/bin/sh
# Tests for dco-check.sh. Every test builds a small git repository of empty commits in a temporary
# directory that this script creates and removes, and runs dco-check.sh there. No network, no real
# clock: commit dates do not matter. A git stub on PATH makes single git calls fail.
#
#   sh scripts/ci/dco-check-test.sh
#
# Needs git. Prints "ok <name>" or "FAIL <name>: <reason> (catches: <defect>)" per test, then the
# counts. Exit status: 0 if every test passed, 1 otherwise.
set -u

case $0 in
*/*) here=${0%/*} ;;
*) here=. ;;
esac
here=$(cd "$here" && pwd)
script=$here/dco-check.sh
if [ ! -f "$script" ]; then
	echo "dco-check.sh not found next to $0" >&2
	exit 1
fi
REAL_GIT=$(command -v git) || {
	echo "git is needed to run these tests" >&2
	exit 1
}

base=$(mktemp -d "${TMPDIR:-/tmp}/dco-check-test.XXXXXX") || exit 1
cleanup() {
	status=$?
	[ -n "$base" ] && rm -rf "$base"
	exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

# A git that fails for one kind of call (STUB_FAIL = author, trailers or revlist) and is the real
# git otherwise.
stubs=$base/stubs
mkdir -p "$stubs"
cat >"$stubs/git" <<'STUB'
#!/bin/sh
case "$*" in
*"%an"*) [ "${STUB_FAIL:-}" != author ] || exit 1 ;;
*"trailers:key=Signed-off-by"*) [ "${STUB_FAIL:-}" != trailers ] || exit 1 ;;
"rev-list "*) [ "${STUB_FAIL:-}" != revlist ] || exit 1 ;;
esac
exec "$REAL_GIT" "$@"
STUB
chmod +x "$stubs/git"

orig_path=$PATH
HOME=$base
GIT_CONFIG_NOSYSTEM=1
GIT_COMMITTER_NAME=Committer
GIT_COMMITTER_EMAIL=committer@example.test
# The author of the commits that git makes itself (merges, tags); commit_by sets its own.
GIT_AUTHOR_NAME=Committer
GIT_AUTHOR_EMAIL=committer@example.test
LC_ALL=C
export HOME GIT_CONFIG_NOSYSTEM GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL LC_ALL REAL_GIT

nl='
'
usage_text='usage: dco-check.sh <base> <head>'
alice_so='Signed-off-by: Alice Example <alice@example.test>'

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
	repo=$cdir/repo
	mkdir -p "$repo"
	PATH=$orig_path
	export PATH
	unset STUB_FAIL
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

# --- repository helpers --------------------------------------------------------------------------
# git_in_repo <git arguments>: git in the fixture repository.
g() { (cd "$repo" && git "$@"); }

# init_repo: an empty repository with one unsigned commit "base" by another person.
init_repo() {
	g init -q . 2>/dev/null
	commit_by 'Base Person' base@example.test 'base commit'
}

# commit_by <author name> <author e-mail> <whole message>: an empty commit; prints nothing.
commit_by() {
	(cd "$repo" && printf '%s\n' "$3" | GIT_AUTHOR_NAME=$1 GIT_AUTHOR_EMAIL=$2 git commit -q --allow-empty --allow-empty-message -F -) ||
		fail "cannot commit"
}

# signed_by_alice <subject>: a commit by Alice with her own sign-off.
signed_by_alice() { commit_by 'Alice Example' alice@example.test "$1${nl}${nl}$alice_so"; }

sha() { g rev-parse "$1"; }

# run_dco <arguments>: runs dco-check.sh in the fixture repository.
run_dco() {
	(cd "$repo" && sh "$script" "$@") </dev/null >"$cdir/out" 2>"$cdir/err"
	rc=$?
}

assert_rc() { assert_eq "exit status" "$1" "$rc"; }
assert_out() { assert_eq stdout "$1" "$(cat "$cdir/out")"; }
assert_err() { assert_eq stderr "$1" "$(cat "$cdir/err")"; }
# The last line of stderr: for failures where the message of git comes first.
assert_err_last() { assert_eq "last line of stderr" "$1" "$(tail -n 1 "$cdir/err")"; }

# assert_merge_made <base>: the fixture has a merge commit after <base>; otherwise a test of merges tests nothing.
assert_merge_made() {
	assert_eq "merge commits after the base" 1 "$(g rev-list --merges "$1..HEAD" | wc -l | tr -d ' ')"
}

# assert_hint: the stderr names the way to fix an unsigned commit.
assert_hint() {
	case $(cat "$cdir/err") in
	*'git rebase --signoff'*) ;;
	*) fail "stderr has no hint on git rebase --signoff: $(cat "$cdir/err")" ;;
	esac
}

# assert_unsigned <sha>...: stdout is exactly one "commit <sha>: no Signed-off-by for its author" line per
# sha, in any order; the exit status is 1 and a hint is printed.
assert_unsigned() {
	assert_rc 1
	assert_hint
	want=$(for s in "$@"; do echo "commit $s: no Signed-off-by for its author"; done | sort)
	got=$(sort "$cdir/out")
	assert_eq "stdout lines" "$want" "$got"
}

assert_passes() {
	assert_rc 0
	assert_out "all commits are signed off"
	assert_err ""
}

# --- tests ---------------------------------------------------------------------------------------
t_all_signed() {
	init_repo
	b=$(sha HEAD)
	signed_by_alice one
	signed_by_alice two
	run_dco "$b" HEAD
	assert_passes
}

t_one_of_two_unsigned() {
	init_repo
	b=$(sha HEAD)
	signed_by_alice good
	commit_by 'Alice Example' alice@example.test 'secret subject text'
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
	case $(cat "$cdir/out" "$cdir/err") in
	*'secret subject text'*) fail "the commit message is printed" ;;
	esac
}

t_all_unsigned_all_named() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test 'one'
	s1=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test 'two'
	s2=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test 'three'
	s3=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$s1" "$s2" "$s3"
}

t_signed_by_someone_else() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "wrong person${nl}${nl}Signed-off-by: Mallory Example <mallory@example.test>"
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

t_signed_by_committer_only() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "committer signs${nl}${nl}Signed-off-by: Committer <committer@example.test>"
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

t_same_name_other_email() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "other mail${nl}${nl}Signed-off-by: Alice Example <alice@other.example.test>"
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

t_same_email_other_name() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "other name${nl}${nl}Signed-off-by: Mallory Example <alice@example.test>"
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

# The sign-off line must equal the whole identity: a longer name that ends in the author's is another person.
t_name_with_extra_prefix() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "longer name${nl}${nl}Signed-off-by: Not Alice Example <alice@example.test>"
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

t_text_after_identity() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "extra text${nl}${nl}Signed-off-by: Alice Example <alice@example.test> (maybe)"
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

# Identities are compared as text, not as patterns: the dot of the name is not a wildcard.
t_dot_in_name_is_not_a_wildcard() {
	init_repo
	b=$(sha HEAD)
	commit_by 'A.ice' alice@example.test "wildcard${nl}${nl}Signed-off-by: Alice <alice@example.test>"
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

t_other_case_passes() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' Alice@Example.TEST "case${nl}${nl}Signed-off-by: ALICE EXAMPLE <alice@example.test>"
	run_dco "$b" HEAD
	assert_passes
}

t_blanks_around_trailer_pass() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "blanks${nl}${nl}Signed-off-by:    Alice Example <alice@example.test>   "
	run_dco "$b" HEAD
	assert_passes
}

t_non_ascii_identity_passes() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Zoë Müller' zoe@example.test "umlauts${nl}${nl}Signed-off-by: Zoë Müller <zoe@example.test>"
	run_dco "$b" HEAD
	assert_passes
}

t_several_signoffs_one_matches() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "co-authored${nl}${nl}Signed-off-by: Bob Example <bob@example.test>${nl}$alice_so${nl}Signed-off-by: Carol Example <carol@example.test>"
	run_dco "$b" HEAD
	assert_passes
}

t_other_trailers_do_not_count() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "wrong trailer key${nl}${nl}Co-authored-by: Alice Example <alice@example.test>"
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

t_signoff_in_middle_paragraph() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "sign-off not last${nl}${nl}$alice_so${nl}${nl}More text after it."
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

# One sign-off line among four lines of prose: git's trailer parser needs at least a quarter of the
# lines of the last paragraph to be trailers, so this is text, not a trailer.
t_signoff_line_among_prose() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "prose${nl}${nl}First line of prose.${nl}Second line of prose.${nl}Third line of prose.${nl}$alice_so${nl}Last line of prose."
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

t_signoff_only_in_subject() {
	init_repo
	b=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test "$alice_so"
	bad=$(sha HEAD)
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

# A merge commit has no sign-off; its parents are checked on their own.
t_unsigned_merge_is_skipped() {
	init_repo
	b=$(sha HEAD)
	g checkout -q -b side
	signed_by_alice 'on side'
	g checkout -q -b other "$b"
	signed_by_alice 'on other'
	g merge -q --no-ff -m 'Merge branch side' side
	assert_merge_made "$b"
	run_dco "$b" HEAD
	assert_passes
}

t_unsigned_commit_inside_merge_fails() {
	init_repo
	b=$(sha HEAD)
	g checkout -q -b side
	commit_by 'Alice Example' alice@example.test 'unsigned on side'
	bad=$(sha HEAD)
	g checkout -q -b other "$b"
	signed_by_alice 'on other'
	g merge -q --no-ff -m 'Merge branch side' side
	assert_merge_made "$b"
	run_dco "$b" HEAD
	assert_unsigned "$bad"
}

t_unsigned_history_before_base_ignored() {
	init_repo
	commit_by 'Alice Example' alice@example.test 'old unsigned'
	b=$(sha HEAD)
	signed_by_alice 'new signed'
	run_dco "$b" HEAD
	assert_passes
}

# The base moved on after the branch was created: its own unsigned commit is not part of the pull request.
t_unsigned_commit_on_moved_base_ignored() {
	init_repo
	fork=$(sha HEAD)
	g checkout -q -b main-moved
	commit_by 'Alice Example' alice@example.test 'unsigned on the base branch'
	moved=$(sha HEAD)
	g checkout -q -b pr "$fork"
	signed_by_alice 'in the pull request'
	run_dco "$moved" pr
	assert_passes
}

t_empty_range() {
	init_repo
	signed_by_alice one
	run_dco HEAD HEAD
	assert_rc 0
	assert_out "no commits to check"
	assert_err ""
}

t_head_behind_base_is_empty() {
	init_repo
	first=$(sha HEAD)
	commit_by 'Alice Example' alice@example.test 'unsigned, but only in the base'
	run_dco HEAD "$first"
	assert_rc 0
	assert_out "no commits to check"
}

t_annotated_tag_as_head() {
	init_repo
	b=$(sha HEAD)
	signed_by_alice one
	g tag -a -m release v1
	run_dco "$b" v1
	assert_passes
}

t_usage() {
	init_repo
	run_dco "$@"
	assert_rc 2
	assert_out ""
	assert_err "$usage_text"
}

# t_unresolvable <base> <head> <the ref named in the message>
t_unresolvable() {
	init_repo
	run_dco "$1" "$2"
	assert_rc 1
	assert_out ""
	assert_err "cannot resolve $3 to a commit"
}

t_tree_is_not_a_commit() {
	init_repo
	run_dco 'HEAD^{tree}' HEAD
	assert_rc 1
	assert_out ""
	assert_err_last 'cannot resolve HEAD^{tree} to a commit'
}

t_outside_repository() {
	other=$cdir/no-repo
	mkdir -p "$other"
	(cd "$other" && sh "$script" HEAD HEAD) </dev/null >"$cdir/out" 2>"$cdir/err"
	rc=$?
	assert_rc 1
	assert_out ""
	assert_err_last 'cannot resolve HEAD to a commit'
}

# A git call that fails must stop the check with exit status 1 and say which commit it was; it must
# not count as "unsigned" or as "nothing to check".
t_git_failure() {
	init_repo
	b=$(sha HEAD)
	signed_by_alice one
	c=$(sha HEAD)
	PATH=$stubs:$orig_path
	STUB_FAIL=$1
	export PATH STUB_FAIL
	run_dco "$b" HEAD
	assert_rc 1
	assert_out ""
	# rev-list fails before any commit is known, so the message is git's own there.
	[ "$1" = revlist ] || assert_err "cannot read commit $c"
}

T all_signed_commits_pass "a signed range refused" t_all_signed
T one_unsigned_of_two_fails_naming_it "the good commit named, or the bad one missed, or the message printed" t_one_of_two_unsigned
T every_unsigned_commit_is_named "only the first unsigned commit reported" t_all_unsigned_all_named
T signoff_by_another_person_fails "any Signed-off-by accepted (author not compared)" t_signed_by_someone_else
T signoff_by_committer_only_fails "the committer taken for the author" t_signed_by_committer_only
T signoff_with_other_email_fails "the name alone compared" t_same_name_other_email
T signoff_with_other_name_fails "the e-mail alone compared" t_same_email_other_name
T signoff_with_longer_name_fails "the identity matched as a substring" t_name_with_extra_prefix
T signoff_with_text_after_identity_fails "the identity matched as a prefix" t_text_after_identity
T signoff_dot_is_not_a_wildcard "the identity used as a pattern" t_dot_in_name_is_not_a_wildcard
T other_trailer_key_does_not_count "any trailer with the identity accepted" t_other_trailers_do_not_count
T identity_case_is_ignored "a different case of name or e-mail refused" t_other_case_passes
T blanks_around_signoff_are_ignored "surrounding blanks make the identities differ" t_blanks_around_trailer_pass
T non_ascii_identity_passes "a non-ASCII name refused" t_non_ascii_identity_passes
T several_signoffs_one_matching_passes "only the first or last sign-off compared" t_several_signoffs_one_matches
T signoff_in_middle_paragraph_fails "a sign-off outside the trailer block accepted" t_signoff_in_middle_paragraph
T signoff_line_among_prose_fails "a sign-off line inside a paragraph of prose accepted" t_signoff_line_among_prose
T signoff_in_subject_fails "a sign-off as the subject line accepted" t_signoff_only_in_subject
T unsigned_merge_commit_is_skipped "a merge commit demanded to be signed" t_unsigned_merge_is_skipped
T unsigned_commit_inside_merge_fails "commits of a merged branch not checked" t_unsigned_commit_inside_merge_fails
T unsigned_commits_before_base_are_ignored "the whole history checked" t_unsigned_history_before_base_ignored
T unsigned_commit_on_moved_base_is_ignored "the symmetric difference checked instead of base..head" t_unsigned_commit_on_moved_base_ignored
T empty_range_passes "nothing to check fails" t_empty_range
T head_behind_base_passes "a negative range fails" t_head_behind_base_is_empty
T annotated_tag_as_head_passes "a tag object not peeled to its commit" t_annotated_tag_as_head

T no_arguments_is_usage "missing arguments accepted" t_usage
T one_argument_is_usage "a missing head accepted" t_usage HEAD
T three_arguments_is_usage "a third argument ignored" t_usage HEAD HEAD HEAD
T option_as_base_is_usage "an option passed on to git" t_usage -x HEAD
T option_as_head_is_usage "an option passed on to git" t_usage HEAD --all
T empty_base_is_usage "an empty ref accepted" t_usage '' HEAD
T empty_head_is_usage "an empty ref accepted" t_usage HEAD ''
T unknown_base_fails "an unknown base treated as an empty range" t_unresolvable nosuchbase HEAD nosuchbase
T unknown_head_fails "an unknown head treated as an empty range" t_unresolvable HEAD nosuchhead nosuchhead
T tree_as_base_fails "a tree accepted as a commit" t_tree_is_not_a_commit
T outside_repository_fails "no repository passes" t_outside_repository
T failing_author_read_fails "a failing git log for the author read as an empty author" t_git_failure author
T failing_trailer_read_fails "a failing git log for the trailers read as no sign-off" t_git_failure trailers
T failing_rev_list_fails "a failing git rev-list read as an empty range" t_git_failure revlist

echo "$total tests run, $passed passed, $failed failed"
[ "$failed" -eq 0 ]
