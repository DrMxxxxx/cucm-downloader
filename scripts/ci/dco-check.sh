#!/bin/sh
# Check the Developer Certificate of Origin sign-off of the commits of a pull request, used by the CI workflow.
# Reads only the git history of the current directory; prints commit hashes, never commit message text.
#
#   dco-check.sh <base> <head>   check every non-merge commit reachable from <head> and not from <base>
#                                (git rev-list --no-merges <base>..<head>); exit 0 when each of them has a
#                                Signed-off-by trailer equal to its author "Name <email>" (case-insensitive,
#                                surrounding blanks ignored) or when there is nothing to check; exit 1 when a
#                                commit has no such trailer or a ref does not resolve to a commit; exit 2 on a
#                                wrong number of arguments or a ref that is empty or starts with -
#
# Commits are checked for the author, not the committer: the author is the person who certifies the origin.
set -eu

die() { echo "$*" >&2; exit 1; }
usage() { echo "usage: dco-check.sh <base> <head>" >&2; exit 2; }

# Lower-cases its input and strips leading and trailing blanks of every line.
normalise() {
	tr '[:upper:]' '[:lower:]' | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//'
}

[ $# -eq 2 ] || usage
for ref in "$1" "$2"; do
	case $ref in
	'' | -*) usage ;;
	esac
done
base=$1
head=$2

# ^{commit} also peels a tag to its commit and rejects a ref that names a tree or blob.
for ref in "$base" "$head"; do
	git rev-parse --verify --quiet "$ref^{commit}" >/dev/null || die "cannot resolve $ref to a commit"
done

commits=$(git rev-list --no-merges "$base..$head")
if [ -z "$commits" ]; then
	echo "no commits to check"
	exit 0
fi

failed=0
for commit in $commits; do
	# Separate commands: a pipeline would hide a failing git, and an empty author would match the empty
	# line git prints for a commit without trailers.
	author=$(git log -1 --format='%an <%ae>' "$commit") || die "cannot read commit $commit"
	trailers=$(git log -1 --format='%(trailers:key=Signed-off-by,valueonly,unfold)' "$commit") ||
		die "cannot read commit $commit"
	author=$(printf '%s\n' "$author" | normalise)
	[ -n "$author" ] || die "commit $commit has an empty author"
	if printf '%s\n' "$trailers" | normalise | grep -Fxq -- "$author"; then
		continue
	fi
	echo "commit $commit: no Signed-off-by for its author"
	failed=1
done

if [ "$failed" -ne 0 ]; then
	echo "Sign off each commit with: git rebase --signoff <base>, then push again (git commit -s signs a new commit)." >&2
	exit 1
fi
echo "all commits are signed off"
