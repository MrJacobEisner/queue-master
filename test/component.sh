#!/usr/bin/env bash
set -euo pipefail

image=${1:-local/sockshop-queue-master:rust}
name=queue-master-test-$$
network="$name"
broker="$name-rabbit"
app="$name-app"
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)

cleanup() {
    result=$?
    if (( result != 0 )); then
        docker logs --tail 40 "$app" >&2 || true
        docker logs --tail 40 "$broker" >&2 || true
    fi
    docker rm -f "$app" "$broker" >/dev/null 2>&1 || true
    docker network rm "$network" >/dev/null 2>&1 || true
}
trap cleanup EXIT

verify_drained() {
    docker exec "$broker" rabbitmqctl -q list_queues name messages_ready messages_unacknowledged |
        awk '$1 == "shipping-task" && $2 == 0 && $3 == 0 { drained = 1 } END { exit !drained }'
    echo "RabbitMQ reports zero ready and zero unacknowledged shipments."
}

docker network create "$network" >/dev/null
docker run -d --name "$app" --network "$network" -p 127.0.0.1::80 "$image" >/dev/null
app_port=$(docker port "$app" 80/tcp | cut -d: -f2)
python3 "$root/test/component.py" "$app_port" disconnected

docker run -d --name "$broker" --network "$network" --network-alias rabbitmq \
    -p 127.0.0.1::5672 rabbitmq:3.6.8 >/dev/null
broker_port=$(docker port "$broker" 5672/tcp | cut -d: -f2)
python3 "$root/test/component.py" "$app_port" consume "$broker_port"
verify_drained

docker stop -t 5 "$broker" >/dev/null
python3 "$root/test/component.py" "$app_port" disconnected
docker start "$broker" >/dev/null
broker_port=$(docker port "$broker" 5672/tcp | cut -d: -f2)
python3 "$root/test/component.py" "$app_port" consume "$broker_port"
verify_drained
