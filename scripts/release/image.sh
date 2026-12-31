#!/usr/bin/env bash
set -euo pipefail

source_dir=${1:?source directory}
platform=${2:?Docker platform}
archive=${3:?OCI archive path}
tooling=$(cd "$(dirname "$0")/../.." && pwd)

# Use the release Dockerfile with the exact tagged source during backfill.
cp "$tooling/.dockerignore" "$source_dir/.dockerignore"
docker buildx build --platform "$platform" --file "$tooling/Dockerfile" \
    --build-arg "SOURCE=${RELEASE_SOURCE:?repository URL}" \
    --build-arg "VERSION=${RELEASE_VERSION:?release version}" \
    --build-arg "REVISION=${RELEASE_REVISION:?source revision}" \
    --provenance=mode=max --sbom=true --output "type=oci,dest=$archive" "$source_dir"

# Load the platform image for testing. Keep the OCI archive with its attestations.
work=$(mktemp -d)
image=kvslate-release-check:$(openssl rand -hex 8)
cleanup() {
    docker image rm "$image" >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT
skopeo --override-os linux --override-arch "${platform#linux/}" copy \
    "oci-archive:$archive" "docker-archive:$work/image.tar:$image"
docker load --input "$work/image.tar"
"$tooling/scripts/docker-check.sh" "$image"
