#!/usr/bin/env python3
"""Isolated-broker publish benchmark; never use against production RabbitMQ.

HTTP request latency is management publish/route-confirm latency, not handler
latency. Broker acknowledgement deltas independently prove consumption.
"""
import argparse
import base64
import concurrent.futures
import http.client
import json
import statistics
import subprocess
import threading
import time
import urllib.request
import uuid


def fetch(url):
    with urllib.request.urlopen(url, timeout=15) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--label", required=True)
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--management-port", type=int, default=18403)
    parser.add_argument("--container", required=True)
    args = parser.parse_args()
    item = fetch("http://localhost:3000/catalogue")[0]
    customer = fetch("http://localhost:3000/customers")["_embedded"]["customer"][0]
    auth = base64.b64encode(b"guest:guest").decode()
    headers = {
        "Authorization": "Basic " + auth,
        "Content-Type": "application/json",
        # RabbitMQ 3.6's old Cowboy server closes persistent management
        # connections without a Connection header. Use one request per socket.
        "Connection": "close",
    }

    def queue():
        connection = http.client.HTTPConnection("127.0.0.1", args.management_port, timeout=10)
        connection.request("GET", "/api/queues/%2F/shipping-task", headers=headers)
        response = connection.getresponse()
        result = json.loads(response.read())
        connection.close()
        return result

    def queue_depth():
        output = subprocess.check_output(
            ["docker", "exec", "rc-qm-rabbit", "rabbitmqctl", "list_queues",
             "name", "messages_ready", "messages_unacknowledged", "consumers"],
            text=True,
        )
        for line in output.splitlines():
            fields = line.split("\t")
            if fields[0] == "shipping-task":
                return dict(zip(["ready", "unacknowledged", "consumers"], map(int, fields[1:])))
        raise RuntimeError("shipping-task queue not found")

    # Wait for management's periodic stats snapshot before capturing a baseline.
    time.sleep(6)
    before = queue()
    depth = queue_depth()
    assert depth["consumers"] == 1, "Only the selected consumer may be running"
    assert depth["ready"] + depth["unacknowledged"] == 0, "Broker must be drained before benchmarking"
    samples = []
    stop = threading.Event()

    def memory():
        while not stop.is_set():
            output = subprocess.check_output(
                ["docker", "stats", "--no-stream", "--format", "{{json .}}", args.container],
                text=True,
            )
            samples.append(json.loads(output))
            stop.wait(1)

    idle = json.loads(subprocess.check_output(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}", args.container],
        text=True,
    ))
    sampler = threading.Thread(target=memory)
    sampler.start()
    start = time.monotonic()
    deadline = start + args.duration

    def worker():
        connection = http.client.HTTPConnection("127.0.0.1", args.management_port, timeout=10)
        latencies = []
        errors = []
        while time.monotonic() < deadline:
            shipment = {
                "id": str(uuid.uuid4()),
                "name": f"Customer {customer['id']}: {item['id']} ({item['price']})",
            }
            body = json.dumps({
                "properties": {
                    "content_type": "application/json",
                    "headers": {"__TypeId__": "works.weave.socks.shipping.entities.Shipment"},
                },
                "routing_key": "shipping-task",
                "payload": json.dumps(shipment, separators=(",", ":")),
                "payload_encoding": "string",
            })
            sent = time.monotonic()
            try:
                connection.request(
                    "POST", "/api/exchanges/%2F/shipping-task-exchange/publish", body, headers
                )
                response = connection.getresponse()
                data = response.read()
                if response.status != 200 or not json.loads(data).get("routed"):
                    errors.append({"status": response.status, "body": data.decode()})
                else:
                    latencies.append((time.monotonic() - sent) * 1000)
                connection.close()
            except Exception as error:
                errors.append(str(error))
                connection.close()
                connection = http.client.HTTPConnection(
                    "127.0.0.1", args.management_port, timeout=10
                )
        connection.close()
        return latencies, errors

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        results = list(pool.map(lambda _: worker(), range(args.concurrency)))
    publish_elapsed = time.monotonic() - start
    latencies = sorted(value for values, _ in results for value in values)
    errors = [error for _, values in results for error in values]
    expected = len(latencies)
    initial_acks = before.get("message_stats", {}).get("ack", 0)
    after = queue()
    drain_deadline = time.monotonic() + 30
    while (
        after.get("message_stats", {}).get("ack", 0) - initial_acks < expected
        or after.get("messages", 0) != 0
    ) and time.monotonic() < drain_deadline:
        time.sleep(1)
        after = queue()
    elapsed_with_snapshot = time.monotonic() - start
    depth_after = queue_depth()
    stop.set()
    sampler.join()

    def percentile(percent):
        return latencies[min(len(latencies) - 1, int(len(latencies) * percent / 100))]

    print(json.dumps({
        "label": args.label,
        "transport": "RabbitMQ 3.6.8 management HTTP publish, Java Shipment type header",
        "concurrency": args.concurrency,
        "duration_seconds": publish_elapsed,
        "routed_messages": expected,
        "publish_requests_per_second": expected / publish_elapsed,
        "publish_latency_ms": {
            "mean": statistics.mean(latencies),
            "p50": percentile(50),
            "p95": percentile(95),
            "p99": percentile(99),
            "max": max(latencies),
        },
        "error_count": len(errors),
        "errors": errors[:10],
        "broker_acknowledged_delta": after.get("message_stats", {}).get("ack", 0) - initial_acks,
        "broker_queue_after": depth_after,
        "elapsed_including_ack_stats_snapshot_seconds": elapsed_with_snapshot,
        "real_data": {
            "customer_id": customer["id"],
            "catalogue_id": item["id"],
            "catalogue_price": item["price"],
        },
        "idle_container_stats": idle,
        "load_container_stats": samples,
    }, indent=2))


if __name__ == "__main__":
    main()
