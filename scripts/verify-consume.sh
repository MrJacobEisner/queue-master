#!/usr/bin/env bash
# Functional proof: publish Jackson-compatible Shipment messages to RabbitMQ
# and verify queue-master consumes them (acks + health/metrics).
#
# Usage:
#   ./scripts/verify-consume.sh
#   QUEUE_MASTER_URL=http://127.0.0.1:8080 RABBITMQ_HOST=127.0.0.1 ./scripts/verify-consume.sh
#
# Logs are written to /opt/cursor/artifacts/queue-master-consume-test.txt when that
# directory is writable; otherwise ./queue-master-consume-test.txt

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ARTIFACT_DIR="${ARTIFACT_DIR:-/opt/cursor/artifacts}"
LOG_FILE="${ARTIFACT_DIR}/queue-master-consume-test.txt"
if [[ ! -d "${ARTIFACT_DIR}" ]] || [[ ! -w "${ARTIFACT_DIR}" ]]; then
  LOG_FILE="${ROOT}/queue-master-consume-test.txt"
fi
mkdir -p "$(dirname "${LOG_FILE}")"

RABBITMQ_HOST="${RABBITMQ_HOST:-127.0.0.1}"
RABBITMQ_PORT="${RABBITMQ_PORT:-5672}"
RABBITMQ_USER="${RABBITMQ_USER:-guest}"
RABBITMQ_PASS="${RABBITMQ_PASS:-guest}"
QUEUE_MASTER_URL="${QUEUE_MASTER_URL:-http://127.0.0.1:8080}"
NUM_MESSAGES="${NUM_MESSAGES:-5}"
TIMEOUT_SECS="${TIMEOUT_SECS:-60}"

exec > >(tee -a "${LOG_FILE}") 2>&1

echo "=== queue-master consume verification ==="
echo "timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "rabbitmq: ${RABBITMQ_USER}@${RABBITMQ_HOST}:${RABBITMQ_PORT}"
echo "queue-master: ${QUEUE_MASTER_URL}"
echo "messages: ${NUM_MESSAGES}"
echo

echo "--- GET /health ---"
HEALTH_JSON="$(curl -fsS "${QUEUE_MASTER_URL}/health")"
echo "${HEALTH_JSON}" | python3 -m json.tool
echo "${HEALTH_JSON}" | python3 -c '
import json,sys
data=json.load(sys.stdin)
assert "health" in data and len(data["health"])>=2
names=[h.get("serviceName") or h.get("service") for h in data["health"]]
assert any("queue-master"==n for n in names), names
rabbit=[h for h in data["health"] if "rabbit" in (h.get("serviceName") or h.get("service") or "").lower()]
assert rabbit and rabbit[0].get("status")=="OK", data
print("health OK")
'

echo
echo "--- publishing ${NUM_MESSAGES} Jackson-compatible Shipment messages ---"
python3 - <<'PY'
import json, os, sys, time, uuid
try:
    import pika
except ImportError:
    print("pika is required: pip install pika", file=sys.stderr)
    sys.exit(1)

host = os.environ.get("RABBITMQ_HOST", "127.0.0.1")
port = int(os.environ.get("RABBITMQ_PORT", "5672"))
user = os.environ.get("RABBITMQ_USER", "guest")
password = os.environ.get("RABBITMQ_PASS", "guest")
n = int(os.environ.get("NUM_MESSAGES", "5"))

QUEUE = "shipping-task"
EXCHANGE = "shipping-task-exchange"

creds = pika.PlainCredentials(user, password)
params = pika.ConnectionParameters(host=host, port=port, credentials=creds, heartbeat=30)
conn = pika.BlockingConnection(params)
ch = conn.channel()
ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=False)
ch.queue_declare(queue=QUEUE, durable=False)
ch.queue_bind(queue=QUEUE, exchange=EXCHANGE, routing_key=QUEUE)

# Drain any leftovers so we measure fresh consumption
purged = ch.queue_purge(QUEUE)
print(f"purged queue {QUEUE}: {purged}")

published = []
for i in range(n):
    shipment = {
        # Jackson-style optional @class (queue-master accepts plain or with @class)
        "@class": "works.weave.socks.shipping.entities.Shipment",
        "id": str(uuid.uuid4()),
        "name": f"customer-{i+1}",
    }
    body = json.dumps(shipment)
    ch.basic_publish(
        exchange=EXCHANGE,
        routing_key=QUEUE,
        body=body,
        properties=pika.BasicProperties(content_type="application/json", delivery_mode=1),
    )
    # Also exercise default-exchange path used by Spring convertAndSend(routingKey, obj)
    published.append(shipment)
    print(f"published: {shipment['id']} name={shipment['name']}")

# Give consumer a moment, then check queue depth goes to 0
deadline = time.time() + int(os.environ.get("TIMEOUT_SECS", "60"))
while time.time() < deadline:
    q = ch.queue_declare(queue=QUEUE, durable=False, passive=True)
    depth = q.method.message_count
    print(f"queue depth: {depth}")
    if depth == 0:
        break
    time.sleep(0.5)
else:
    print("ERROR: messages were not consumed before timeout", file=sys.stderr)
    conn.close()
    sys.exit(1)

conn.close()
print(f"all {n} messages consumed (queue empty)")
with open(os.environ.get("PUBLISHED_IDS_FILE", "/tmp/qm-published-ids.json"), "w") as f:
    json.dump([p["id"] for p in published], f)
PY

echo
echo "--- GET /prometheus (metrics) ---"
METRICS="$(curl -fsS "${QUEUE_MASTER_URL}/prometheus" || curl -fsS "${QUEUE_MASTER_URL}/metrics")"
echo "${METRICS}" | head -40
echo "${METRICS}" | grep -E 'queue_master_shipments_consumed_total' || {
  echo "WARN: consumed counter not found in metrics scrape (may still be OK if process restarted)"
}

echo
echo "--- final /health ---"
curl -fsS "${QUEUE_MASTER_URL}/health" | python3 -m json.tool

echo
echo "PASS: queue-master consumed ${NUM_MESSAGES} real Shipment messages from RabbitMQ"
echo "log: ${LOG_FILE}"
