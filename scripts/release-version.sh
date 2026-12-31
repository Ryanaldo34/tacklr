#!/usr/bin/env bash
# Print the version of a component's release tag: <directory>/vX.Y.Z, or
# vX.Y.Z for the root's. It fails on any other tag.
# Usage: scripts/release-version.sh TAG DIRECTORY
set -euo pipefail

tag=$1 directory=$2
prefix=v
[[ "$directory" == . ]] || prefix=$directory/v
version=${tag#"$prefix"}
if [[ "$tag" != "$prefix$version" || ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "::error::$tag is not a release tag of $directory: ${prefix}X.Y.Z" >&2
  exit 1
fi
echo "$version"
