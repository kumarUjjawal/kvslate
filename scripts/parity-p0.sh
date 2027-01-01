#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
root=$PWD
unset CARGO_TARGET_DIR
mkdir -p target/parity-f0
work=$(mktemp -d "$root/target/parity-f0/run.XXXXXXXX")
trap 'rm -rf "$work"' EXIT

cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked -- --nocapture
cargo build --locked --bins

for check in cli skeleton strings hashes resp3 scans transactions collections; do
    python3 scripts/check.py "$check"
done
# The cluster families run below with their fault cases.
for family in sets lists zsets keys json streams stream_groups bloom sortedint tdigest timeseries pubsub scripting search adminops changes; do
    PYTHONPATH=scripts python3 -m "wire_checks.$family"
done
python3 scripts/qualification-check.py
python3 scripts/tls-check.py
python3 scripts/backup-check.py
python3 scripts/client-smoke.py
PYTHONPATH=scripts python3 -m wire_checks.replication --faults
# Host idle sleep can exhaust a durable handoff deadline during the fixture.
failover=(python3 -m wire_checks.failover --faults)
if [[ $(uname -s) == Darwin ]]; then
    failover=(/usr/bin/caffeinate -i "${failover[@]}")
fi
PYTHONPATH=scripts "${failover[@]}"
python3 scripts/qualification.py --tls >target/parity-f0/qualification.json

# Build the last format-1-only revision used for compatibility testing.
mkdir "$work/baseline"
git archive 51bafff | tar -x -C "$work/baseline"
cargo build --locked --bin kvslated --manifest-path "$work/baseline/Cargo.toml"
# The historical binary needs an unmarked store for its own format drill.
KVSLATE_PARITY_CAPTURE=0 python3 scripts/check.py formats --baseline-binary "$work/baseline/target/debug/kvslated"
KVSLATE_PARITY_CAPTURE=0 PYTHONPATH=scripts python3 -m wire_checks.cluster --faults --clients \
    --baseline-binary "$work/baseline/target/debug/kvslated"
PYTHONPATH=scripts python3 -m wire_checks.cluster_move
PYTHONPATH=scripts python3 -m wire_checks.cluster_move --faults
PYTHONPATH=scripts python3 -m wire_checks.cluster_live
PYTHONPATH=scripts python3 -m wire_checks.cluster_live --faults
PYTHONPATH=scripts python3 -m wire_checks.cluster_live_clients

# This runs the fault and TTL checks before the full copy and SIGKILL verification.
daemon="$root/target/debug/kvslated"
if [[ ${KVSLATE_PARITY_CAPTURE:-0} == 1 ]]; then
    # The migration fixture deliberately starts its daemon with a clean environment.
    daemon="$work/kvslated-capture"
    cat >"$daemon" <<'DAEMON'
#!/bin/sh
export KVSLATE_CHANGE_CAPTURE=1
exec "$(dirname "$0")/../../debug/kvslated" "$@"
DAEMON
    chmod +x "$daemon"
fi
python3 scripts/kvrocks-migration.py --keys 1000 \
    --importer target/debug/kvslate-migrate --daemon "$daemon"

# Build the active source for the same pinned Linux arm64 image as the LunaTV pilot.
runtime=$(PYTHONPATH=scripts python3 -c 'import runpy; print(runpy.run_path("scripts/lunatv-pilot.py")["RUNTIME"])')
mkdir -p "$work/linux" target/parity-f0/cargo-home
linux_target=(--rm --platform linux/arm64)
if [[ -n ${KVSLATE_PARITY_LINUX_VOLUME:-} ]]; then
    linux_target+=(--mount "type=volume,source=$KVSLATE_PARITY_LINUX_VOLUME,target=/tmp/kvslate-target")
fi
docker run "${linux_target[@]}" \
    --mount "type=bind,source=$root,target=/work,readonly" \
    --mount "type=bind,source=$work/linux,target=/out" \
    --mount "type=bind,source=$root/target/parity-f0/cargo-home,target=/cache" \
    -e CARGO_HOME=/cache -e CARGO_TARGET_DIR=/tmp/kvslate-target -w /work "$runtime" \
    sh -ec 'cargo build --locked --release --bins && cp "$CARGO_TARGET_DIR"/release/kvslated "$CARGO_TARGET_DIR"/release/kvslate-migrate /out'
python3 scripts/lunatv-pilot.py "$work/linux" --report target/parity-f0/lunatv.json
echo 'P0 regression gate passed'
