#!/usr/bin/env bash
set -euo pipefail

images=${1:?directory of OCI archives}
verify=$(dirname "$0")/verify.py
owner=$(printf '%s' "$REPOSITORY_OWNER" | LC_ALL=C tr '[:upper:]' '[:lower:]')
image="ghcr.io/$owner/kvslate"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

inspect() {
    if skopeo inspect --raw "docker://$image:$1" >"$work/index.json" 2>"$work/inspect.err"; then
        return 0
    fi
    if grep -Eqi 'manifest unknown|name unknown|: not found$' "$work/inspect.err"; then
        return 1
    fi
    cat "$work/inspect.err" >&2
    exit 2
}

if inspect "$RELEASE_VERSION"; then
    jq -e --arg revision "$RELEASE_REVISION" --arg version "$RELEASE_VERSION" '
        .annotations["org.opencontainers.image.revision"] == $revision and
        .annotations["org.opencontainers.image.version"] == $version and
        ([.manifests[].platform | select(.os == "linux") | .architecture] | sort) == ["amd64", "arm64"]
    ' "$work/index.json" >/dev/null
    digest=$(skopeo manifest-digest "$work/index.json")
    echo "Reuse $image:$RELEASE_VERSION at $digest"
else
    refs=()
    for arch in amd64 arm64; do
        archive="$images/kvslate-linux-$arch.oci.tar"
        skopeo inspect --raw "oci-archive:$archive" >"$work/index.json"
        digest=$(skopeo manifest-digest "$work/index.json")
        ref="$image@$digest"
        skopeo copy --all --preserve-digests --retry-times 3 "oci-archive:$archive" "docker://$ref"
        refs+=("$ref")
    done
    docker buildx imagetools create --tag "$image:$RELEASE_VERSION" \
        --annotation "index:org.opencontainers.image.source=$RELEASE_SOURCE" \
        --annotation "index:org.opencontainers.image.version=$RELEASE_VERSION" \
        --annotation "index:org.opencontainers.image.revision=$RELEASE_REVISION" \
        --annotation "index:org.opencontainers.image.licenses=Apache-2.0" \
        --metadata-file "$work/metadata.json" "${refs[@]}"
    digest=$(jq -er '."containerimage.descriptor".digest' "$work/metadata.json")
fi

tags=()
for alias in "$RELEASE_MINOR" latest; do
    if [[ -z $alias || ( $alias == latest && $RELEASE_LATEST != true ) ]]; then continue; fi
    if inspect "$alias"; then
        if [[ $(skopeo manifest-digest "$work/index.json") == "$digest" ]]; then
            echo "$image:$alias already uses $digest"
            continue
        fi
        current=$(jq -er '.annotations["org.opencontainers.image.version"]' "$work/index.json")
        older=0
        python3 "$verify" is-older "$RELEASE_VERSION" "$current" || older=$?
        if ((older == 0)); then
            echo "Keep $image:$alias at $current"
            continue
        fi
        if ((older != 1)); then exit "$older"; fi
    fi
    tags+=(--tag "$image:$alias")
done
if ((${#tags[@]})); then docker buildx imagetools create "${tags[@]}" "$image@$digest"; fi
echo "$image@$digest"
