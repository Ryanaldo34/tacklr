#!/usr/bin/env bash
# Make the draft GitHub release of a component's tag, unless it has one. Its
# notes list the commits that changed PATHS since the component's last
# release that was not a prerelease. It fails when the release is published.
# Usage: scripts/draft-release.sh TAG DIRECTORY TITLE PATH...
set -euo pipefail

tag=$1 directory=$2 title=$3
shift 3
version=$("$(dirname "$0")/release-version.sh" "$tag" "$directory")

case "$(gh release view "$tag" --json isDraft -q .isDraft 2>/dev/null || true)" in
true) exit 0 ;;
false)
  echo "::error::$tag is published, and GitHub keeps a published release's assets fixed: publish another tag" >&2
  exit 1
  ;;
esac

notes=
if last=$(git describe --tags --abbrev=0 --match "${tag%"$version"}[0-9]*" --exclude '*-*' "$tag^" 2>/dev/null); then
  notes=$(git log --reverse --format='- %s' "$last..$tag" -- "$@")
fi
flags=()
[[ "$version" != *-* ]] || flags+=(--prerelease)
gh release create "$tag" --draft --verify-tag --title "$title v$version" --notes "$notes" "${flags[@]}"
