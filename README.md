# ingestkit

Generic, config-driven ingestion pipeline in Go (stdlib only).

```
Sources (http, file) -> Queue (bounded, backpressure) -> Workers: transforms -> batched Sink
                                                                      |-> DLQ (bad records, failed batches)
```

## Run
```
go run ./cmd/ingestd -config configs/example.json
curl -XPOST localhost:8080/ingest -d '{"id":"1","name":"a"}'     # object, array, or NDJSON
curl localhost:9090/metrics                                       # counters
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

## Next steps
Postgres sink (batch upsert), HTTP-poller source, durable queue, auth on /ingest, tests.
