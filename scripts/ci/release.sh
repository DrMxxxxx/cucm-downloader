#!/bin/sh
# Release steps shared by the image workflows. Run from the repository root.
# Never prints a secret: credentials go to curl on stdin only.
#
#   release.sh version <tag>          check <tag> (v<semver>), print the version
#   release.sh compose-version <v>    fail unless deploy/compose.yaml has exactly one image line
#                                     for the downloader and its tag is <v>; print the image
#   release.sh created <commit>       print the commit time as UTC, YYYY-MM-DDTHH:MM:SSZ
#   release.sh verify                 check the labels and the notices file of the built $IMAGE
#                                     against $VERSION, $SHA and $CREATED
#   release.sh absent <image>         exit 0 only on an authenticated 404 for <image> on Docker Hub;
#                                     credentials in $DOCKERHUB_USERNAME and $DOCKERHUB_TOKEN
#   release.sh push <image>           docker push <image>, print <name>@sha256:<digest> on stdout
#                                     (the output of docker push goes to stderr)
#
# Exit status: 0 ok, 1 check failed or bad value, 2 usage.
set -eu

die() { echo "$*" >&2; exit 1; }

usage() {
	echo "usage: release.sh version|compose-version|created|verify|absent|push" >&2
	exit 2
}

# A value for a curl config file in double quotes.
quote() { printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'; }

# What download/Dockerfile sets and verify expects. Keep these equal to the Dockerfile; a test checks it.
LABEL_LICENSES='Apache-2.0'
LABEL_SOURCE='https://github.com/DrMxxxxx/cucm-downloader'
LABEL_TITLE='cucm-downloader'
LABEL_URL='https://github.com/DrMxxxxx/cucm-downloader'
LABEL_DOCUMENTATION='https://github.com/DrMxxxxx/cucm-downloader/blob/main/download/README.md'
LABEL_BUFFER_CONTRACT=6
NOTICES_IN_IMAGE=/usr/share/doc/cucm-downloader/THIRD_PARTY_NOTICES.txt
NOTICES_IN_REPOSITORY=download/THIRD_PARTY_NOTICES.txt
# What compose-version expects in the compose file.
COMPOSE_FILE=deploy/compose.yaml
COMPOSE_IMAGE=docker.io/drmxxxxx/cucm-downloader
# What absent talks to: fixed hosts, no realm taken from an answer.
HUB_TOKEN_URL=https://auth.docker.io/token
HUB_TOKEN_SERVICE=registry.docker.io
HUB_REGISTRY_URL=https://registry-1.docker.io
HUB_IMAGE_PATTERN='^docker\.io/[a-z0-9]+([._-][a-z0-9]+)*/[a-z0-9]+([._-][a-z0-9]+)*:[0-9]+\.[0-9]+\.[0-9]+$'

accept='application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json'

# Fail unless the value has no CR or LF: either would start a new line in a curl config file.
no_line_break() {
	case "$2" in *"
"* | *"$(printf '\r')"*) die "$1 contains a line break" ;; esac
}

# One argument that does not start with a dash.
one_argument() {
	[ "$1" -eq 1 ] || usage
	case "$2" in -*) usage ;; esac
}

cmd=${1:-}
[ $# -gt 0 ] && shift

case "$cmd" in
version)
	[ $# -eq 1 ] || usage
	tag=$1
	prefix=v
	# The whole string first: grep alone tests line by line and would pass a value with a newline.
	case "$tag" in '' | *[!a-z0-9.-]*) die "tag is not ${prefix}<semver>" ;; esac
	printf '%s\n' "$tag" | grep -Eq "^${prefix}[0-9]+\.[0-9]+\.[0-9]+$" || die "tag is not ${prefix}<semver>"
	printf '%s\n' "${tag#"$prefix"}"
	;;

compose-version)
	# The compose file of the release must name the image of the tag being released.
	one_argument $# "${1:-}"
	version=$1
	[ -n "$version" ] || usage
	image_pattern=$(printf '%s' "$COMPOSE_IMAGE" | sed 's/[.]/\\./g; s|/|\\/|g')
	[ -r "$COMPOSE_FILE" ] || die "cannot read $COMPOSE_FILE"
	found=$(tr -d '\r' <"$COMPOSE_FILE" |
		sed -n "s/^[[:space:]]*image:[[:space:]]*$image_pattern:\([^[:space:]][^[:space:]]*\)[[:space:]]*\$/\1/p")
	if [ -n "$found" ] && [ "$found" = "$version" ]; then
		echo "$COMPOSE_IMAGE:$version"
		exit 0
	fi
	case "$found" in
	'' | *"
"*) found='no or several image lines' ;;
	esac
	die "$COMPOSE_FILE names $found, the tag is $version"
	;;

created)
	# The commit time, not the wall clock: the same commit always gives the same label.
	one_argument $# "${1:-}"
	commit=$1
	git rev-parse --verify --quiet "$commit^{commit}" >/dev/null || die "unknown commit $commit"
	TZ=UTC0 git log -1 --date=format-local:%Y-%m-%dT%H:%M:%SZ --format=%cd "$commit"
	;;

verify)
	[ $# -eq 0 ] || usage
	: "${IMAGE:?}" "${VERSION:?}" "${SHA:?}" "${CREATED:?}"
	oci=org.opencontainers.image
	failed=0
	# The value of one label; an absent label gives an empty string.
	check_label() {
		actual=$(docker image inspect --format "{{index .Config.Labels \"$1\"}}" "$IMAGE") ||
			die "cannot inspect $IMAGE"
		if [ "$actual" = "$2" ]; then
			echo "label $1: ok"
		else
			echo "label $1: expected \"$2\", found \"$actual\"" >&2
			failed=1
		fi
	}
	check_label "$oci.version" "$VERSION"
	check_label "$oci.revision" "$SHA"
	check_label "$oci.created" "$CREATED"
	check_label "$oci.licenses" "$LABEL_LICENSES"
	check_label "$oci.source" "$LABEL_SOURCE"
	check_label "$oci.title" "$LABEL_TITLE"
	check_label "$oci.url" "$LABEL_URL"
	check_label "$oci.documentation" "$LABEL_DOCUMENTATION"
	check_label buffer-contract "$LABEL_BUFFER_CONTRACT"

	# The notices file in the image must be byte-equal to the one in the repository. docker cp writes
	# a tar to a file; each step is checked on its own so that no error is piped away.
	workdir=$(mktemp -d)
	container=
	cleanup() {
		[ -z "$container" ] || docker rm -f "$container" >/dev/null 2>&1 || true
		rm -rf "$workdir"
	}
	trap cleanup EXIT
	trap 'exit 1' HUP INT TERM
	container=$(docker create "$IMAGE") || die "cannot create a container from $IMAGE"
	if docker cp "$container:$NOTICES_IN_IMAGE" - >"$workdir/notices.tar" 2>"$workdir/cp.err" &&
		tar -xOf "$workdir/notices.tar" >"$workdir/notices.txt"; then
		if cmp -s "$workdir/notices.txt" "$NOTICES_IN_REPOSITORY"; then
			echo "notices file: ok"
		else
			echo "notices file in the image differs from $NOTICES_IN_REPOSITORY" >&2
			failed=1
		fi
	else
		echo "notices file $NOTICES_IN_IMAGE is missing or unreadable in the image: $(cat "$workdir/cp.err")" >&2
		failed=1
	fi
	[ $failed = 0 ] || die "the image $IMAGE does not match the release: not pushed"
	echo "image $IMAGE verified"
	;;

absent)
	# Decide only on the answer to an authenticated request: Docker Hub may answer 404 for a private
	# repository to anyone else.
	one_argument $# "${1:-}"
	image=$1
	[ -n "${DOCKERHUB_USERNAME:-}" ] && [ -n "${DOCKERHUB_TOKEN:-}" ] ||
		die "DOCKERHUB_USERNAME and DOCKERHUB_TOKEN must be set"
	no_line_break DOCKERHUB_USERNAME "$DOCKERHUB_USERNAME"
	no_line_break DOCKERHUB_TOKEN "$DOCKERHUB_TOKEN"
	# The whole string first: grep tests line by line and would pass a value with a newline.
	case "$image" in *"
"*) die "not a docker.io image of the form docker.io/<namespace>/<name>:<x.y.z>" ;; esac
	printf '%s\n' "$image" | grep -Eq "$HUB_IMAGE_PATTERN" ||
		die "not a docker.io image of the form docker.io/<namespace>/<name>:<x.y.z>"
	repository=${image#docker.io/}
	repository=${repository%:*}
	tag=${image##*:}
	body=$(printf 'user = "%s:%s"\n' "$(quote "$DOCKERHUB_USERNAME")" "$(quote "$DOCKERHUB_TOKEN")" |
		curl -sS -f -m 30 -K - -G "$HUB_TOKEN_URL" \
			--data-urlencode "service=$HUB_TOKEN_SERVICE" \
			--data-urlencode "scope=repository:$repository:pull") ||
		die "no token from $HUB_TOKEN_URL"
	token=$(printf '%s' "$body" | jq -r '.token // .access_token // empty') ||
		die "cannot read the token answer of $HUB_TOKEN_URL as JSON"
	[ -n "$token" ] || die "no token in the answer of $HUB_TOKEN_URL"
	no_line_break "the token from $HUB_TOKEN_URL" "$token"
	url="$HUB_REGISTRY_URL/v2/$repository/manifests/$tag"
	code=$(printf 'header = "Authorization: Bearer %s"\n' "$(quote "$token")" |
		curl -sS -I -o /dev/null -w '%{http_code}' -m 30 -K - -H "Accept: $accept" "$url") ||
		die "registry not reachable: $url"
	case "$code" in
	404) echo "$image is not on Docker Hub yet" ;;
	200) die "$image is already on Docker Hub: versions are never overwritten" ;;
	*) die "unexpected answer $code from $url (authenticated)" ;;
	esac
	;;

push)
	one_argument $# "${1:-}"
	image=$1
	case "${image##*/}" in *:*) ;; *) die "$image has no tag" ;; esac
	out=$(docker push "$image") || { printf '%s\n' "$out" >&2; die "push failed"; }
	printf '%s\n' "$out" >&2
	digest=$(printf '%s\n' "$out" | grep -o 'digest: sha256:[0-9a-f]\{64\}' | tail -1 | cut -d' ' -f2)
	[ -n "$digest" ] || die "no digest in the output of docker push"
	printf '%s@%s\n' "${image%:*}" "$digest"
	;;

*) usage ;;
esac
