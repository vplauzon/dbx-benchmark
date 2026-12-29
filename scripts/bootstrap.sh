#!/usr/bin/env bash
# Installs a published emitter on a node. Usage: bootstrap.sh <owner/repo> <release-tag>
# <release-tag> is a version tag (v0.1.0) or "latest", the build of the newest main commit.
# The checksum is fetched every time, so a new build under the same tag is reinstalled.
set -euo pipefail

repo=$1
release=$2
root=/opt/dbx-benchmark
target="$root/$release"
asset=dbx-emitter-linux-x86_64.tar.gz
base="https://github.com/$repo/releases/download/$release"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
curl -fsSL --retry 5 -O "$base/$asset.sha256"
if [[ ! -x "$target/dbx-emitter" ]] || ! cmp -s "$asset.sha256" "$target/$asset.sha256"; then
  curl -fsSL --retry 5 -O "$base/$asset"
  sha256sum -c "$asset.sha256"
  rm -rf "$target"
  mkdir -p "$target"
  tar -xzf "$asset" -C "$target"
  cp "$asset.sha256" "$target/"
fi

ln -sfn "$target/dbx-emitter" "$root/dbx-emitter"
echo "emitter $release ($(cut -c1-12 "$target/$asset.sha256")) ready"