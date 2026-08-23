#!/usr/bin/env bash
# check-action-pins.sh — reject a mutable third-party action reference in any
# active GitHub Actions workflow.
#
# A `uses:` pointing at a branch or a tag is a promise that whoever controls
# that ref cannot move it. Nobody makes that promise: a tag is mutable, a
# branch is mutable by definition, and `@master` on a release-tag trigger means
# the first `v*` tag runs whatever that repository contained at that instant,
# with this repository's token. The only immutable ref is a full commit SHA
# (`docker://` images: a digest). So the rule is mechanical — 40 hex characters
# or the gate fails — and it is enforced here rather than in review, because
# review is exactly what missed the four `@master`/`@main` refs this script was
# written for.
#
# The trailing `# vX.Y.Z` comment is required too. A bare SHA is immutable but
# unreadable; without the version nobody can tell whether a pin is a year stale,
# so the pin rots quietly and that is the same failure with a longer fuse.
#
# Runs in `make check` (the `actions` target, alongside actionlint). Every run
# self-tests first: a checker that never fires is worthless, so the detector is
# aimed at a fixture of known-bad refs before it is aimed at the repository, and
# a detector that misses the fixture fails the gate on the spot.
#
# Usage: check-action-pins.sh [workflow-dir]   (default .github/workflows)
set -euo pipefail

# scan <file> — print one "file:line: reason: ref" finding per offending
# `uses:`. Prints nothing for a clean file. Never exits non-zero itself; the
# caller decides, so the self-test can drive it over deliberately bad input.
scan() {
	local file=$1 lineno=0 line value comment
	while IFS= read -r line || [ -n "$line" ]; do
		lineno=$((lineno + 1))

		# Skip comment lines — a commented-out `uses:` runs nothing.
		[[ $line =~ ^[[:space:]]*# ]] && continue
		# `- uses: <value>` or `uses: <value>`, quoted or not.
		[[ $line =~ ^[[:space:]]*(-[[:space:]]+)?uses:[[:space:]]+(.*)$ ]] || continue

		value=${BASH_REMATCH[2]}
		# Split the ref from any trailing comment.
		if [[ $value =~ ^([^[:space:]]+)[[:space:]]*(#.*)?$ ]]; then
			comment=${BASH_REMATCH[2]}
			value=${BASH_REMATCH[1]}
		else
			comment=""
		fi
		value=${value%\"}
		value=${value#\"}
		value=${value%\'}
		value=${value#\'}

		case $value in
		./* | .\\* | "."*)
			# A local action lives in this repository at this commit; it is
			# already as pinned as the checkout is.
			continue
			;;
		docker://*)
			if [[ $value =~ @sha256:[0-9a-f]{64}$ ]]; then
				continue
			fi
			echo "$file:$lineno: container image not pinned by digest (want @sha256:<64 hex>): $value"
			continue
			;;
		esac

		if [[ $value != *@* ]]; then
			echo "$file:$lineno: action reference has no ref at all (want @<40-hex commit SHA>): $value"
			continue
		fi

		local ref=${value##*@}
		if [[ ! $ref =~ ^[0-9a-f]{40}$ ]]; then
			echo "$file:$lineno: mutable action reference '@$ref' (want a full 40-hex commit SHA): $value"
			continue
		fi
		if [[ -z $comment ]]; then
			echo "$file:$lineno: SHA pin carries no version comment (want '# vX.Y.Z' so a stale pin is visible): $value"
			continue
		fi
	done <"$file"
}

# self_test — prove the detector fires. Every known-bad line below must be
# reported and the known-good ones must not; otherwise the gate is a no-op and
# we say so loudly instead of printing a green tick.
self_test() {
	local dir bad good out rc=0
	dir=$(mktemp -d)
	# shellcheck disable=SC2064 # expand dir now, at trap-set time
	trap "rm -rf '$dir'" RETURN

	bad=$dir/bad.yml
	cat >"$bad" <<-'YAML'
		jobs:
		  j:
		    steps:
		      - uses: aquasecurity/trivy-action@master
		      - uses: github/codeql-action/init@main
		      - uses: actions/checkout@v4
		      - uses: actions/checkout@9c091bb21b7c1c1d1991bb908d89e4e9dddfe3e0
		      - uses: "some/action@1234567890abcdef1234567890abcdef1234567G" # v1
		      - uses: docker://alpine:3.22
		      - uses: some/action
	YAML
	local want=7
	out=$(scan "$bad" || true)
	local got=0
	[ -n "$out" ] && got=$(printf '%s\n' "$out" | wc -l | tr -d ' ')
	if [ "$got" -ne "$want" ]; then
		echo "check-action-pins: SELF-TEST FAILED — the detector caught $got of $want planted mutable refs." >&2
		echo "$out" >&2
		rc=1
	fi

	good=$dir/good.yml
	cat >"$good" <<-'YAML'
		jobs:
		  j:
		    steps:
		      # - uses: aquasecurity/trivy-action@master   (commented out, inert)
		      - uses: actions/checkout@9c091bb21b7c1c1d1991bb908d89e4e9dddfe3e0 # v7.0.0
		      - uses: ./.github/actions/local
		      - uses: docker://alpine@sha256:14358309a308569c32bdc37e2e0e9694be33a9d99e68afb0f5ff33cc1f695dce
		      - name: not a uses line
		        run: echo "uses: evil/action@master"
	YAML
	out=$(scan "$good" || true)
	if [ -n "$out" ]; then
		echo "check-action-pins: SELF-TEST FAILED — the detector flagged correctly pinned refs:" >&2
		echo "$out" >&2
		rc=1
	fi
	return $rc
}

main() {
	local dir=${1:-.github/workflows}

	self_test || exit 1
	if [ "${1:-}" = "--self-test" ]; then
		echo "check-action-pins: self-test ok"
		exit 0
	fi

	[ -d "$dir" ] || {
		echo "check-action-pins: no such directory: $dir" >&2
		exit 1
	}

	local findings="" file out
	while IFS= read -r file; do
		out=$(scan "$file")
		[ -n "$out" ] && findings+="$out"$'\n'
	done < <(find "$dir" -type f \( -name '*.yml' -o -name '*.yaml' \) | sort)

	if [ -n "$findings" ]; then
		echo "check-action-pins: mutable action references found — pin each to a full commit SHA" >&2
		printf '%s' "$findings" >&2
		echo "  resolve a tag: curl -s https://api.github.com/repos/<owner>/<repo>/git/ref/tags/<tag>" >&2
		echo "  (if object.type is \"tag\", dereference: .../git/tags/<object.sha> -> .object.sha)" >&2
		echo "  see docs/dev/08-release-ops.md" >&2
		exit 1
	fi
	echo "check-action-pins: all workflow actions pinned to commit SHAs"
}

main "$@"
