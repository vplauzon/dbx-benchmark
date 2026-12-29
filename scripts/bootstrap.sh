#!/usr/bin/env bash
# Installs a released emitter on a node. Usage: bootstrap.sh <owner/repo> <release-tag>
set -euo pipefail

repo=$1
release=$2
root=/opt/dbx-benchmark
target="$root/$release"
asset=dbx-emitter-linux-x86_64.tar.gz

if [[ ! -x "$target/dbx-emitter" ]]; then
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  cd "$work"
  base="https://github.com/$repo/releases/download/$release"
  curl -fsSL --retry 5 -O "$base/$asset" -O "$base/$asset.sha256"
  sha256sum -c "$asset.sha256"
  mkdir -p "$target"
  tar -xzf "$asset" -C "$target"
fi

ln -sfn "$target/dbx-emitter" "$root/dbx-emitter"
echo "emitter $release ready"
