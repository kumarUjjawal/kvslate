#!/usr/bin/env bash
set -euo pipefail

dist=${1:?release asset directory}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
release="$work/release.json"

# Check the current tag again before changing a release.
tag_exists=false
refs=$(gh api "repos/$GH_REPO/git/matching-refs/tags/$RELEASE_TAG")
if jq -e --arg ref "refs/tags/$RELEASE_TAG" 'any(.[]; .ref == $ref)' <<<"$refs" >/dev/null; then
    test "$(gh api "repos/$GH_REPO/commits/$RELEASE_TAG" --jq .sha)" = "$RELEASE_REVISION"
    tag_exists=true
elif [[ $RELEASE_BACKFILL == true ]]; then
    echo "The backfill tag is missing." >&2
    exit 1
fi

gh api --paginate --slurp "repos/$GH_REPO/releases?per_page=100" |
    jq -e --arg tag "$RELEASE_TAG" 'flatten | map(select(.tag_name == $tag)) |
        if length > 1 then error("Multiple releases use the selected tag") else .[0] // {} end' >"$release"

if jq -e 'has("id") | not' "$release" >/dev/null; then
    test "$RELEASE_BACKFILL" = false
    flags=(--draft)
    if [[ $RELEASE_PRERELEASE == true ]]; then flags+=(--prerelease); fi
    gh release create "$RELEASE_TAG" --target "$RELEASE_REVISION" --title "$RELEASE_TAG" \
        --notes-file "$dist/notes.md" "${flags[@]}"
    draft=true
else
    draft=$(jq -er '.draft | tostring' "$release")
    if [[ $draft == true ]]; then
        test "$RELEASE_BACKFILL" = false
        if [[ $tag_exists == false ]]; then
            test "$(jq -er .target_commitish "$release")" = "$RELEASE_REVISION"
        fi
    fi
fi

complete() {
    local archive name checksum
    jq -e 'any(.assets[]?; .name == "SHA256SUMS" and .state == "uploaded")' "$release" >/dev/null || return 1
    gh release download "$RELEASE_TAG" --pattern SHA256SUMS --output "$work/SHA256SUMS" 2>/dev/null || return 1
    for archive in "$dist"/*.tar.gz; do
        name=${archive##*/}
        checksum=$(awk -v name="$name" '$2 == name { print $1 }' "$work/SHA256SUMS")
        [[ $checksum =~ ^[0-9a-f]{64}$ ]] || return 1
        jq -e --arg name "$name" --arg digest "sha256:$checksum" \
            'any(.assets[]; .name == $name and .state == "uploaded" and .digest == $digest)' \
            "$release" >/dev/null || return 1
    done
}

if complete; then
    echo "The release already has the archives and matching checksums."
else
    gh release upload "$RELEASE_TAG" --clobber "$dist"/*.tar.gz
    gh release upload "$RELEASE_TAG" --clobber "$dist/SHA256SUMS"
fi

if [[ $draft == true ]]; then
    gh release edit "$RELEASE_TAG" --draft=false --latest="$RELEASE_LATEST"
fi
