#!/usr/bin/env bash
set -euo pipefail

version=${1:?release version}
curl --fail --silent --show-error --retry 3 --max-time 20 https://index.crates.io/kv/sl/kvslate |
    jq -sc --arg version "$version" 'any(.[]; .vers == $version)'
