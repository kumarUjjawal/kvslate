#!/usr/bin/env bash
set -euo pipefail

image=${1:?Usage: scripts/docker-check.sh IMAGE}
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
name=kvslate-check-$(openssl rand -hex 8)
volume=
containers=()

cleanup() {
    local status=$?
    for container in "${containers[@]}"; do
        if ((status != 0)); then docker logs --tail 30 "$container" >&2 || true; fi
        docker rm -fv "$container" >/dev/null || true
    done
    if [[ -n $volume ]]; then docker volume rm "$volume" >/dev/null || true; fi
    rm -rf "$work"
}
trap cleanup EXIT

health() {
    local container=$1 expected=$2 state deadline=$((SECONDS + 75))
    while ((SECONDS < deadline)); do
        state=$(docker inspect -f '{{.State.Status}} {{.State.Health.Status}}' "$container")
        if [[ $state == "running $expected" ]]; then return; fi
        if [[ $state != running\ * ]]; then break; fi
        sleep 1
    done
    echo "Expected $expected, got $state" >&2
    return 1
}

port() {
    local binding
    binding=$(docker port "$1" "$2/tcp")
    printf '%s\n' "${binding##*:}"
}

client() {
    REDISCLI_AUTH="$KVSLATE_PASSWORD" redis-cli --tls --cacert "$work/ca.pem" \
        -h 127.0.0.1 -p "$redis_port" --raw "$@"
}

stop() {
    local elapsed
    elapsed=$(python3 - "$1" <<'PY'
import subprocess
import sys
import time

start = time.monotonic()
subprocess.run(["docker", "stop", "--timeout", "10", sys.argv[1]],
               check=True, stdout=subprocess.DEVNULL)
elapsed = time.monotonic() - start
print(f"{elapsed:.3f}")
if elapsed >= 10:
    sys.exit("Docker stop took at least 10 seconds")
PY
    )
    test "$(docker inspect -f '{{.State.ExitCode}}' "$1")" = 0
    printf '%s stop: %s s, exit 0\n' "$2" "$elapsed"
}

PYTHONPATH="$root/scripts" python3 -c 'from tls_fixture import fixture; import sys; fixture(sys.argv[1])' "$work"
mkdir "$work/tls"
# The keys are disposable. Container users must be able to read the files.
install -m 0644 "$work/cert.pem" "$work/tls/rustfs_cert.pem"
install -m 0644 "$work/key.pem" "$work/tls/rustfs_key.pem"
install -m 0644 "$work/ca.pem" "$work/tls/ca.pem"
export KVSLATE_PASSWORD RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
KVSLATE_PASSWORD=$(openssl rand -hex 24)
RUSTFS_ACCESS_KEY=$(openssl rand -hex 16)
RUSTFS_SECRET_KEY=$(openssl rand -hex 24)
AWS_ACCESS_KEY_ID=$RUSTFS_ACCESS_KEY
AWS_SECRET_ACCESS_KEY=$RUSTFS_SECRET_KEY

opts=(--read-only -e KVSLATE_PASSWORD -e KVSLATE_TLS_CERT=/tls/rustfs_cert.pem \
    -e KVSLATE_TLS_KEY=/tls/rustfs_key.pem --mount "type=bind,source=$work/tls,target=/tls,readonly")
volume=$(docker volume create "$name")
local_db=$(docker create "${opts[@]}" --name "$name-local" -p 127.0.0.1::6379 \
    --mount "type=volume,source=$volume,target=/var/lib/kvslate" "$image")
containers+=("$local_db")
docker start "$local_db" >/dev/null
health "$local_db" healthy
redis_port=$(port "$local_db" 6379)
test "$(docker exec "$local_db" id -u)" = 999
docker exec "$local_db" sh -ec 'test "$(cat /proc/1/comm)" = kvslated; command -v kvslated kvslate-migrate kvslate-supervisor' >/dev/null
test "$(env -u REDISCLI_AUTH redis-cli --tls --cacert "$work/ca.pem" -p "$redis_port" --raw GET proof)" \
    = 'NOAUTH Authentication required.'
test "$(client SET proof local)" = OK
test "$(client GET proof)" = local
docker kill --signal STOP "$local_db" >/dev/null
health "$local_db" unhealthy
docker kill --signal CONT "$local_db" >/dev/null
health "$local_db" healthy
echo 'Local health: healthy, unhealthy while stopped, healthy after resume'
stop "$local_db" Local
docker start "$local_db" >/dev/null
health "$local_db" healthy
redis_port=$(port "$local_db" 6379)
test "$(client GET proof)" = local
echo 'Local value survived restart on a read-only root with a data volume'
stop "$local_db" Local

# Share the RustFS network namespace. The test uses HTTPS only on loopback.
rustfs=$(docker create --name "$name-rustfs" -p 127.0.0.1::9000 -p 127.0.0.1::6379 \
    -e RUSTFS_ACCESS_KEY -e RUSTFS_SECRET_KEY -e RUSTFS_TLS_PATH=/tls -e RUSTFS_CONSOLE_ENABLE=false \
    --mount "type=bind,source=$work/tls,target=/tls,readonly" \
    rustfs/rustfs@sha256:8cc9801755448b71a786705ce76692c77e14936cccd87cf2fc31842e58f4d1ff)
containers=("$rustfs" "${containers[@]}")
docker start "$rustfs" >/dev/null
bucket=$name
rustfs_url="https://127.0.0.1:$(port "$rustfs" 9000)"
curl --silent --show-error --fail --noproxy '*' --max-time 2 --retry 15 --retry-all-errors \
    --retry-delay 1 --cacert "$work/ca.pem" --aws-sigv4 'aws:amz:us-east-1:s3' \
    --user "$RUSTFS_ACCESS_KEY:$RUSTFS_SECRET_KEY" -X PUT "$rustfs_url/$bucket" >/dev/null
s3_db=$(docker create "${opts[@]}" --name "$name-s3" --network "container:$rustfs" \
    -e "KVSLATE_S3_BUCKET=$bucket" -e KVSLATE_S3_PREFIX=store -e AWS_REGION=us-east-1 \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_ENDPOINT_URL=https://127.0.0.1:9000 \
    -e SSL_CERT_FILE=/tls/ca.pem "$image")
containers=("$s3_db" "${containers[@]}")
docker start "$s3_db" >/dev/null
health "$s3_db" healthy
redis_port=$(port "$rustfs" 6379)
test "$(client SET proof s3)" = OK
test "$(client GET proof)" = s3
stop "$s3_db" S3
docker start "$s3_db" >/dev/null
health "$s3_db" healthy
test "$(client GET proof)" = s3
echo 'RustFS value survived restart'
stop "$s3_db" S3
docker image inspect -f 'Image {{.Os}}/{{.Architecture}}: {{.Size}} bytes' "$image"
