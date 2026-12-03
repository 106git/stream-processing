# Stream processing

A Go HTTP service journals events before acknowledging them. One process owns a volume. Set `PULSESTREAM_WORKERS` to 1–64; it defaults to eight. The queue holds 256 waiting events in addition to active workers.

```sh
go run .
curl -H 'Content-Type: application/json' -d '{"id":"demo","data":{"value":1}}' http://127.0.0.1:8080/v1/events
go test -race ./...
```

Use `PULSESTREAM_DATA` for the journal directory and `PULSESTREAM_ADDR` for the listener. Keep the listener on loopback for local use. Docker Compose binds the published port to loopback and persists the journal in a volume. Health and counters are available at `/healthz` and `/metrics`.

## Admission and recovery

A full queue returns 429 with `Retry-After`. An identical retained ID and stored payload is accepted without duplicate dispatch when already pending or terminal. Reusing an ID with different stored bytes returns 409. The local terminal-file sink is idempotent by event ID. Independent events have no global output order.

A signal gives the process ten seconds to stop HTTP handlers and drain workers. If time expires, it exits unsuccessfully. Startup requeues accepted events without a terminal marker. Windows skips directory sync. Linux CI exercises SIGKILL, restart and SIGTERM using a local journal; physical power-loss durability and hosted deployment remain unverified.

After retry exhaustion, the event is retained as a dead letter. Set `PULSESTREAM_REPLAY_TOKEN` to enable `POST /v1/operator/dead-letters/{id}/replays/{request}`. Send the token as a bearer credential and reuse the request ID if the response is lost.

Event records, terminal files and replay receipts remain on disk indefinitely. Together they support recovery, duplicate detection and replay. Monitor volume growth. Removing records changes those guarantees.
