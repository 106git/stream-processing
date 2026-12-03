# Stream processing

A Go HTTP service that journals events before acknowledging them. Eight workers consume a bounded channel. A full queue returns 429, and submitting different bytes under an existing ID returns 409. Restart requeues accepted events without a terminal record.

```sh
go run .
curl -H 'Content-Type: application/json' -d '{"id":"demo","data":{"value":1}}' http://127.0.0.1:8080/v1/events
go test -race ./...
go test -run '^$' -bench BenchmarkJournalAdmission -benchmem ./...
```

The HTTP listener also exposes `/healthz` and `/metrics`. Use `PULSESTREAM_DATA` to select a journal directory and `PULSESTREAM_ADDR` to bind the listener. Keep it on loopback for local use. Docker Compose maps the listener to loopback and persists the journal in a volume.

After retries fail, the event receives a dead-letter record. To enable operator replay, set `PULSESTREAM_REPLAY_TOKEN` to a local high-entropy secret. Send `POST /v1/operator/dead-letters/{id}/replays/{request}` with that bearer token. Reuse the same request ID if the response is lost.

The local file sink is idempotent by event ID. A remote sink would need its own deduplication. The service processes independent events and does not guarantee global output order. One process owns each volume and terminal records are retained indefinitely. Windows skips directory sync. Prior Windows tests exercised hard restart, console shutdown and authorized replay. The benchmark measures local journal admission and drain, including disk sync. Kubernetes, ECS and physical power-loss recovery have no execution evidence in this release.
## Worker and shutdown bounds

Set `PULSESTREAM_WORKERS` to 1–64. It defaults to eight. The queue still holds 256 waiting events. On a signal the process allows ten seconds for HTTP admission to stop and workers to drain. A deadline exits unsuccessfully and leaves unfinished accepted journal records for restart replay. Terminal records and replay receipts are retained. Compaction would need an explicit ID deduplication retention rule.
