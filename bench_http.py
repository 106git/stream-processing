"""Closed-loop HTTP admission benchmark. Run against a fresh dedicated journal."""
import argparse
import collections
import concurrent.futures
import http.client
import json
import math
import platform
import time
import uuid
from urllib.parse import urlsplit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=16)
    args = parser.parse_args()
    if args.requests <= 0 or args.concurrency <= 0:
        parser.error("requests and concurrency must be positive")
    url = urlsplit(args.url)
    if url.scheme not in {"http", "https"} or not url.hostname or url.path not in {"", "/"}:
        parser.error("url must be an HTTP origin")
    prefix = uuid.uuid4().hex
    client_type = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection

    def run(worker):
        statuses = collections.Counter()
        admitted_ms = []
        connection = client_type(url.hostname, url.port, timeout=10)
        try:
            for number in range(worker, args.requests, args.concurrency):
                body = json.dumps({"id": f"{prefix}-{number}", "data": {"value": number}})
                start = time.perf_counter_ns()
                try:
                    connection.request("POST", "/v1/events", body, {"Content-Type": "application/json"})
                    response = connection.getresponse()
                    response.read()
                except (OSError, http.client.HTTPException):
                    statuses["transport_error"] += 1
                    connection.close()
                    continue
                statuses[str(response.status)] += 1
                if response.status == 202:
                    admitted_ms.append((time.perf_counter_ns() - start) / 1e6)
        finally:
            connection.close()
        return statuses, admitted_ms

    start = time.perf_counter()
    statuses = collections.Counter()
    latencies = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        for counts, durations in executor.map(run, range(args.concurrency)):
            statuses.update(counts)
            latencies.extend(durations)
    elapsed = time.perf_counter() - start
    latencies.sort()
    print(json.dumps({
        "url": args.url, "requests": args.requests, "concurrency": args.concurrency,
        "elapsed_seconds": elapsed, "statuses": statuses,
        "admissions_per_second": len(latencies) / elapsed,
        "admission_latency_ms": {
            f"p{p}": latencies[math.ceil(p * len(latencies) / 100) - 1] if latencies else None
            for p in (50, 95, 99)
        },
        "client_platform": platform.platform(), "python": platform.python_version(),
        "scope": "HTTP admission including reads and fsync before 202. No retries or drain timing.",
    }, indent=2))


if __name__ == "__main__":
    main()
