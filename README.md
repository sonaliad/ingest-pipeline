# ingestkit

Generic, config-driven ingestion pipeline in Go (stdlib only).

```
Sources (http, file) -> Queue (bounded, backpressure) -> Workers: transforms -> batched Sink
                                                                      |-> DLQ (bad records, failed batches)
```

## Event envelope (the contract)
Every client event uses this wrapper; only `payload` is free-form:
```json
{ "event_id": "<uuid-v7>", "schema_type": "dom.snapshot", "schema_version": "1.2",
  "timestamp_ms": 1733580000000, "source": "browser-ext", "payload": { } }
```
`payload` is validated against `schemas/<schema_type>@<major>.json` (a client on 1.0 or 1.2 uses the `@1` file; breaking changes ship as `@2`). A new event type = a new schema file, no code or new route.

## Edge (front door): `edge` source
`POST /v1/ingest/batch` takes an array, single object or NDJSON, optionally `Content-Encoding: gzip`.
- Auth: `X-Api-Key` or `Authorization: Bearer`; the key maps to a tenant (stamped on records, never taken from the client). Keys come from env vars (`key_env`) or a hash (`key_sha256`). No keys configured = refuses to start (`allow_anonymous` is for local dev only).
- Limits enforced before parsing: `max_body_bytes`, `max_decompressed_bytes` (gzip-bomb guard), `max_event_bytes`, `max_batch_events`.
- Privacy: client IPs and headers are never stored.
- Invalid events (bad envelope, unknown schema, payload fails schema) go to the DLQ with the reason; the response says which indexes were rejected. Valid events in the same batch still flow.
- Downstream full: `429` + `Retry-After`. Retrying is safe (events carry `event_id`).
- `routes` on a source sends a `schema_type` to a specific lane (example: `dom.snapshot` -> `bulk`).

## Run
```
export INGEST_DEV_KEY=dev-secret-123
go run ./cmd/ingestd -config configs/example.json
curl -XPOST localhost:8080/v1/ingest/batch -H "X-Api-Key: $INGEST_DEV_KEY" -d '{
  "event_id":"01938f3e-7b1a-7c2d-8a3b-4c5d6e7f8001","schema_type":"telemetry.event","schema_version":"1.0",
  "timestamp_ms":1733580000000,"source":"browser-ext","payload":{"event":"block_click"}}'
curl localhost:9090/metrics                                       # counters
go test -race ./...
```

## Lanes
A config defines one or more lanes; each is an independent queue -> workers -> transforms -> sink path, and each source is bound to a lane.
- `telemetry` (streaming): small JSON events, ~500ms flush, many workers. Latency over efficiency.
- `bulk` (micro-batch): HTML/DOM, screenshots, raw logs. Heavy fields are moved to a blob store by the `offload_blob` transform (record keeps a `blob_uri`), batches are bounded by bytes (`max_batch_bytes`), and the `rotating` sink writes gzipped, time-partitioned files (`dt=/hr=`). Throughput and storage cost over latency.
Metrics are per lane (`records_received{lane}` etc.).

## Extend (the whole point)
| Add a...  | Implement                         | Register in `init()`        |
|-----------|-----------------------------------|-----------------------------|
| source    | `source.Source`                   | `source.Register("x", ...)` |
| transform | `transform.Transform`             | `transform.Register(...)`   |
| sink      | `sink.Sink` (make Write idempotent on `Record.ID`) | `sink.Register(...)` |
| blob store | `blob.Store` (S3/GCS)            | `blob.Register(...)`        |
| queue     | `queue.Queue` (Kafka/Redpanda/NATS) | swap in `main.go`         |

Then reference it by `type` in the JSON config. No core changes needed.

## Semantics
- At-least-once delivery; use `Record.ID` (hash of source+payload) to upsert.
- Full queue blocks sources: HTTP returns 503 + Retry-After.
- Sink failures retry with exponential backoff, then the batch goes to the DLQ.
- SIGINT/SIGTERM drains the queue and flushes before exit.
- The in-memory queue loses data on a crash. Swap in a durable queue when that matters.

## Pending

**To build, in order:**
1. **Durable queue + acks**: replace the in-memory queue (NATS JetStream / Redpanda / disk log); ack only after the sink write; split edge and consumers into separate processes.
2. **Tests + retry fix**: pipeline, shutdown, offload_blob, rotating sink; interruptible backoff with jitter; load benchmark.
3. **Consumers**: dedupe on `event_id`, routing by `schema_type`, per-key ordering.
4. **Storage**: Parquet cold storage (partitioned by `schema_type`/date), S3/GCS blob store, presigned-URL endpoint for heavy payloads.
5. **Observability**: Prometheus metrics (ingest rate, consumer lag, DLQ rate), `/readyz`, structured logs.
6. **Ops**: Dockerfile, "add a source/sink" guide, config validation + env overrides, DLQ replay, zstd.

Hot sinks (ClickHouse, embedding/VLM jobs) and a Postgres sink: add when a real destination exists.
