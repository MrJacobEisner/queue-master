#!/usr/bin/env python3
"""Capture side-by-side HTTP contracts from isolated Java and Rust containers."""
import datetime
import http.client
import json


def capture(port, method, path):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    connection.request(method, path)
    response = connection.getresponse()
    body = response.read().decode()
    result = {
        "status": response.status,
        "content_type": response.getheader("Content-Type"),
        "allow": response.getheader("Allow"),
        "body": body,
    }
    connection.close()
    return result


results = {}
for method, path in [
    ("GET", "/health"),
    ("HEAD", "/health"),
    ("POST", "/health"),
    ("OPTIONS", "/health"),
    ("GET", "/missing"),
    ("GET", "/prometheus"),
    ("GET", "/metrics"),
]:
    java = capture(18400, method, path)
    rust = capture(18401, method, path)
    matches = {
        "status": java["status"] == rust["status"],
        "content_type": java["content_type"] == rust["content_type"],
        "allow": java["allow"] == rust["allow"],
    }
    if path not in ["/prometheus", "/metrics"]:
        def normalized(body):
            if not body:
                return body
            value = json.loads(body)
            if "health" in value:
                for health in value["health"]:
                    datetime.datetime.fromisoformat(health.pop("date").replace("Z", "+00:00"))
            value.pop("timestamp", None)
            # Dict equality ignores order, so compare serialized key order too.
            return json.dumps(value)
        matches["body_except_timestamps"] = normalized(java["body"]) == normalized(rust["body"])
    results[f"{method} {path}"] = {"java": java, "rust": rust, "matches": matches}
print(json.dumps(results, indent=2))
