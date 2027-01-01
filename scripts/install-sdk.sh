#!/usr/bin/env bash
# Fetch the x86-64 Linux SDK used by CI into a new directory.
set -euo pipefail
dest=${1:?usage: scripts/install-sdk.sh NEW_DIRECTORY}
if [[ $(uname -sm) != 'Linux x86_64' ]]; then
    echo 'This SDK archive requires x86-64 Linux.' >&2
    exit 1
fi
archive=$(mktemp)
trap 'rm -f "$archive"' EXIT
curl --fail --location --retry 3 --output "$archive" \
    'https://github.com/DarrylGamroth/PipeWireAO_jll.jl/releases/download/PipeWireAO-v5.0.0%2B0/PipeWireAO.v5.0.0.x86_64-linux-gnu.tar.gz'
echo "a6bfd4e3fef1029a02feaecdc6abc59adf8ab33bd6182ab2464034f283971319  $archive" | sha256sum --check
mkdir "$dest"
tar -xzf "$archive" -C "$dest"
