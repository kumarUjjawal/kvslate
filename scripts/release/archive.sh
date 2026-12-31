#!/usr/bin/env bash
set -euo pipefail

source_dir=${1:?source directory}
output_dir=${2:?output directory}
version=${3:?release version}
target=${4:?Rust target}

mkdir -p "$output_dir"
output_dir=$(cd "$output_dir" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
name="kvslate-$version-$target"
stage="$work/$name"
mkdir "$stage"
cd "$source_dir"

rustc -vV | grep -Fx "host: $target"
cargo build --release --locked --bins --target "$target" --config profile.release.strip=true
programs="target/$target/release"
install -m 0755 "$programs/kvslated" "$programs/kvslate-migrate" "$programs/kvslate-supervisor" "$stage"
install -m 0644 LICENSE NOTICE README.md "$stage"
# Exclude AppleDouble files from macOS archives.
COPYFILE_DISABLE=1 tar -C "$work" -czf "$output_dir/$name.tar.gz" "$name"
