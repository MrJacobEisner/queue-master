"""Exercise the Queue Master container with the Sock Shop RabbitMQ version."""
import json
import sys
from datetime import datetime
from time import monotonic, sleep
from urllib.error import URLError
from urllib.request import urlopen

import pika


def retry(check):
    deadline = monotonic() + 60
    while monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (URLError, ConnectionResetError, pika.exceptions.AMQPConnectionError):
            pass
        sleep(0.1)
    raise RuntimeError(f"Timed out waiting for {check.__name__}")


def read(path):
    with urlopen(f"http://127.0.0.1:{sys.argv[1]}{path}", timeout=2) as response:
        return response.read().decode()


def health_is(expected):
    checks = json.loads(read("/health"))["health"]
    assert [item["service"] for item in checks] == [
        "queue-master",
        "queue-master-rabbitmq",
    ]
    assert checks[0]["status"] == "OK"
    for item in checks:
        datetime.fromisoformat(item["date"].replace("Z", "+00:00"))
    return checks[1]["status"] == expected


def counters():
    return {name: int(value) for name, value in (
        line.split() for line in read("/prometheus").splitlines()
        if line.startswith("queue_master_")
    )}


def consume():
    retry(lambda: health_is("OK"))
    before = counters()
    assert before["queue_master_rabbitmq_connected"] == 1
    connection = pika.BlockingConnection(
        pika.ConnectionParameters("127.0.0.1", int(sys.argv[3]))
    )
    channel = connection.channel()
    count = 500
    started = monotonic()
    shipment = pika.BasicProperties(
        content_type="application/json",
        headers={"__TypeId__": "works.weave.socks.shipping.entities.Shipment"},
    )
    try:
        channel.basic_publish("", "shipping-task", b"invalid task")
        for i in range(count):
            exchange = "" if i % 2 == 0 else "shipping-task-exchange"
            body = json.dumps({"id": f"shipment-{i}", "name": f"order-{i}"})
            channel.basic_publish(exchange, "shipping-task", body, shipment)

        def drained():
            now = counters()
            return (
                now["queue_master_shipments_acknowledged_total"]
                == before["queue_master_shipments_acknowledged_total"] + count
                and now["queue_master_shipments_rejected_total"]
                == before["queue_master_shipments_rejected_total"] + 1
            )

        retry(drained)
        assert channel.queue_declare("shipping-task", passive=True).method.message_count == 0
    finally:
        connection.close()
    elapsed = monotonic() - started
    print(f"Acknowledged {count} shipments via both routes in {elapsed:.3f}s "
          f"({count / elapsed:.1f} shipments/s), rejected one malformed task, queue empty.")


if sys.argv[2] == "disconnected":
    retry(lambda: health_is("err"))
    assert counters()["queue_master_rabbitmq_connected"] == 0
    print("Health reports RabbitMQ disconnected.")
else:
    consume()
