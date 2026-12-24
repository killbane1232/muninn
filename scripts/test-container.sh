#!/usr/bin/env bash
# Start the published entrypoint without exposing a port outside the container.
set -euo pipefail
image=${1:?Usage: bash scripts/test-container.sh IMAGE}
volume=$(docker volume create)
container=
cleanup() {
    if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null || true; fi
    docker volume rm "$volume" >/dev/null || true
}
trap cleanup EXIT
for pass in 1 2; do
    container=$(docker run -d -v "$volume:/data" \
        -v "$PWD/examples/rns/server.conf:/data/rns/config:ro" "$image")
    for attempt in {1..30}; do
        [[ $(docker inspect --format '{{.State.Running}}' "$container") == true ]]
        if docker exec "$container" bash -c 'test -s /data/rns/muninn.identity && test -s /data/muninn.db && exec 3<>/dev/tcp/127.0.0.1/4242' 2>/dev/null; then
            break
        fi
        if [[ "$attempt" == 30 ]]; then echo "Muninn failed to start" >&2; exit 1; fi
        sleep 1
    done
    [[ $(docker exec "$container" id -u) == 10001 ]]
    current=$(docker exec "$container" sha256sum /data/rns/muninn.identity)
    if [[ "$pass" == 1 ]]; then
        original=$current
    else
        [[ "$current" == "$original" ]]
    fi
    docker stop "$container" >/dev/null
    docker rm "$container" >/dev/null
    container=
done
echo "Muninn TCP, SQLite, non-root UID and RNS identity reuse passed"
