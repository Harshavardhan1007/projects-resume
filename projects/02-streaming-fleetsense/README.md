# Project 2 — FleetSense: Real-Time Fleet Telemetry, Fraud & Surge (Streaming)

> **Read `../../ARCHITECTURE.md` Part A + Part C first.** This file is the build guide.

---

## 1. The problem statement

A last-mile delivery / ride-hailing operator runs 20k active drivers. Ops currently learns about a missed SLA from the customer, and about driver fraud from a monthly audit. Losses: SLA penalties, incentive fraud (GPS spoofing, fake trips, collusion), and surge pricing that reacts 15 minutes too late.

**Objective:** an event-driven pipeline that detects ETA breaches, fraud patterns, and demand/supply imbalance within **seconds**, with exactly-once semantics into analytics storage and at-least-once into alerting.

**Success criteria:** end-to-end p95 latency < 30 s from ping to dashboard; sustained 10k events/s on one laptop; zero data loss across a broker restart; zero duplicate rows in the gold Delta table after a forced micro-batch retry; state size stable over a 12-hour soak.

---

## 2. Build order

### Stage 0 — Contracts first
Define Avro schemas for `gps.pings`, `trip.events`, `support.messages` and register them with `BACKWARD` compatibility. Define the DLQ envelope (`original_payload`, `topic`, `partition`, `offset`, `error_class`, `error_message`, `failed_at`, `schema_id`). Define the alert envelope with a deterministic `alert_id` (hash of rule + entity + window) so downstream dedupe is possible.

### Stage 1 — Infrastructure
Redpanda + Console + Schema Registry + Postgres (`wal_level=logical`) + Kafka Connect/Debezium + MinIO + serving store + Prometheus/Grafana. Create topics with explicit partition counts and retention (see `ARCHITECTURE.md` C.3). Set `min.insync.replicas` and understand what it means even in a single-broker dev setup.

### Stage 2 — Producers (this is a real engineering exercise, not filler)
A **fleet simulator** that:
- Holds N drivers, each with a state machine and a route sampled between real city coordinates (use OSM-derived or straight-line + jitter; H3 for zoning).
- Emits GPS pings at 1–5 s intervals with realistic speed, plus configurable **anomaly injection**: teleport, frozen position, accuracy degradation, clock skew, duplicate emission, out-of-order emission.
- Emits trip lifecycle events with occasional missing `trip_completed` (so your session-window fallback earns its place).
- Producer config to reason about: `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`, `linger.ms`, `batch.size`, `compression.type=zstd`, `retries`. **Be able to explain each.**
- Rate is a config knob so you can run load tests (1k → 20k msg/s).

Also: a weather API poller, a support-chat text generator, and Debezium capturing `drivers`/`orders` from Postgres.

### Stage 3 — Bronze streams
One Structured Streaming query per topic. Keep the raw `value` bytes plus Kafka metadata. Append to Delta with a dedicated checkpoint per query. `maxOffsetsPerTrigger` set. Trigger: `processingTime="30 seconds"` for dev; know when you'd use `availableNow` (catch-up / batch-like replay) or continuous.

**Why keep raw bytes?** Because if your Avro deserialisation logic has a bug, you replay from bronze instead of hoping Kafka retention still holds the data.

### Stage 4 — Silver streams
Logic design per query:
1. Deserialize with the registry schema. Wrap in a try-path: successful rows continue, failures go to the DLQ **within the same micro-batch** using `foreachBatch` (write good rows to Delta, bad rows to the DLQ topic + quarantine table, atomically enough to be recoverable).
2. `withWatermark("event_ts", "10 minutes")` then `dropDuplicatesWithinWatermark(["event_id"])`.
3. **Stream–static join** to dimension Delta tables. Note that a static side is re-read each micro-batch — cache it and refresh on a schedule; understand the staleness trade-off.
4. **Stream–stream join** `trip_started` ⟕ `trip_completed`: left-outer requires watermarks on *both* sides plus a time-range condition, otherwise Spark can't ever emit the null-matched rows or clean state. Explain why in your README.
5. Enrichment: haversine distance from previous ping (needs per-driver ordering — use stateful processing, not a window function, since windows over unbounded streams don't behave like batch), implied speed, H3 index at resolution 8, zone lookup.

### Stage 5 — Gold: aggregations + stateful rules
- **Tumbling 1-min per hex:** demand = trip requests, supply = distinct available drivers, `surge_ratio = demand / max(supply,1)`. Output mode `update` to the serving store, `append` to Delta (append needs the watermark to close the window — know the difference between `append`, `update`, `complete` and which sinks support which).
- **Sliding 5-min/1-min:** ETA breach rate per zone.
- **Session window** keyed by `trip_id` with a gap of 15 min: closes trips that never sent a completion event.
- **`flatMapGroupsWithState` keyed by `driver_id`:** the core of the project.
  - State: last ping (ts, lat, lon), current trip id, trip start time, cumulative distance, recent customer ids (bounded ring buffer), consecutive-idle count.
  - On each ping: compute implied speed from state; emit `FRAUD_TELEPORT` if speed > 200 km/h or distance jump > threshold with sub-second delta; emit `FRAUD_FROZEN_GPS` if identical coordinates for > N pings while status is EN_ROUTE; emit `SLA_ETA_RISK` when projected arrival > promised time; emit `FRAUD_COLLUSION` when the same driver↔customer pair exceeds a baseline in a rolling period.
  - **Set `GroupStateTimeout.EventTimeTimeout`** and remove state on trip completion or timeout. Without this the job dies — reproduce that failure deliberately, then fix it, and write it up.
- **Sentiment** on `support.messages` via a pandas UDF (batched); aggregate per zone/driver per 5 min.

### Stage 6 — Sinks (exactly-once discipline)
- **Delta gold:** `foreachBatch` doing a `MERGE` keyed on a deterministic business key, guarded by the idempotent-write pattern so a replayed `batchId` is a no-op. Verify by killing the driver mid-batch and confirming counts.
- **Serving store:** upsert (`ON CONFLICT DO UPDATE`) — naturally idempotent. Batch writes, don't write per row.
- **Snowflake:** micro-batch → stage files → `COPY INTO` (or Snowpipe on the R2/S3 prefix). Dedupe on load key.
- **Alerts topic:** produce with an idempotent producer; consumers dedupe by `alert_id`. Explicitly document: alerts are at-least-once by design because a missed fraud alert costs more than a duplicate one.

### Stage 7 — Serving + dashboard
Streamlit live ops page (auto-refresh 5–10 s): hex map coloured by surge ratio, ETA-breach leaderboard, open alerts with a ping-trail drill-down, throughput/lag/state panels, and a historical tab powered by Snowflake.

### Stage 8 — Observability, chaos, tuning
- `StreamingQueryListener` → Prometheus → Grafana. Panels: input vs processed rate, batch duration vs trigger interval, watermark lag, state rows, DLQ rate, consumer lag per group.
- Run every drill in `ARCHITECTURE.md` D.1 relevant to streaming and record the outcome.
- Load test at 1k / 5k / 10k / 20k msg/s and produce a scaling table.

---

## 3. Streaming concepts you must be able to explain because you built them

| Concept | Where it appears here |
|---|---|
| Event time vs processing time vs ingestion time | Simulator injects clock skew; all logic is event-time |
| Watermarks and the completeness/latency trade-off | 10-min watermark; late events routed, not dropped silently |
| Output modes (append/update/complete) and sink compatibility | Append to Delta, update to serving store |
| Trigger types (`processingTime`, `availableNow`, `once`, continuous) | Dev vs catch-up vs replay |
| Exactly-once vs at-least-once vs at-most-once | Delta MERGE vs alerts topic — a deliberate, defended choice |
| Checkpointing, offsets, WAL, state store | Recovery drill from a killed driver |
| Stateful ops and state TTL | `flatMapGroupsWithState` with event-time timeout |
| Stream-static vs stream-stream joins | Dim enrichment vs trip start/end pairing |
| Backpressure | `maxOffsetsPerTrigger` + lag alerting |
| Schema evolution on a stream | Registry compatibility mode + DLQ on incompatible payloads |
| Kafka partitioning, keys, ordering guarantees | Per-driver ordering + resulting skew |
| Consumer groups, rebalancing, offset commit semantics | Debezium + Spark consumer behaviour |
| Idempotent producers and transactions | Producer config, and why Spark doesn't use Kafka transactions for its sinks |
| Kappa vs Lambda architecture | You have both projects — compare them explicitly |

---

## 4. Testing strategy

| Level | What |
|---|---|
| Unit | Haversine, fraud rule predicates, state-transition function (pure function over `(state, event) → (state, outputs)`), schema (de)serialisation |
| Stateful logic | Feed a scripted event sequence into the state function offline and assert emitted alerts — do **not** need a cluster for this |
| Integration | `MemoryStream` source + in-memory sink; assert outputs for a canned stream, including out-of-order and late events |
| Contract | Register a v2 schema; assert BACKWARD-compatible change passes and a breaking change is rejected |
| Chaos | Broker kill, checkpoint delete, poison message, 10x rate spike, duplicate injection, driver kill mid-batch |
| Soak | 12-hour run at target rate; assert state size and memory plateau |
| Correctness | Inject a known count of events, assert exactly that many rows in gold after forced retries |

---

## 5. Performance tuning targets to measure

| Knob | Effect to measure |
|---|---|
| Kafka partitions (6 → 12 → 24) | Parallelism vs per-partition overhead |
| `maxOffsetsPerTrigger` | Batch duration stability after a lag spike |
| Trigger interval | Batch duration must stay < trigger interval |
| Producer `linger.ms` / `batch.size` / `compression` | Throughput and network bytes |
| `spark.sql.shuffle.partitions` for stateful stages | State store file count; note that changing it after start invalidates state |
| RocksDB state store vs default HDFS-backed | GC pressure and max state size |
| Changelog checkpointing | Recovery time after failure |
| Watermark 5 vs 10 vs 30 min | State size vs late-event capture rate |
| Broadcast vs shuffle for the static dim join | Batch duration |
| Sink batch size to Postgres | Write latency per micro-batch |

Record everything in a scaling table: `rate → batch duration → lag → state rows → CPU/mem`.

---

## 6. Interview talking points this project earns you

1. "Exactly-once" explained precisely: Kafka gives at-least-once delivery; end-to-end effective-exactly-once comes from checkpointed offsets + idempotent sinks — and here's the MERGE that makes it true.
2. A state-store OOM you caused, diagnosed, and fixed with timeouts + watermarks.
3. A defended latency/completeness trade-off on watermark length, with the late-event rate you measured.
4. Partition-key skew from keying on `driver_id`, detected via per-partition lag, and the mitigation.
5. Schema evolution governed by a registry with a DLQ path — no 3 am breakages.
6. CDC via Debezium contrasted against the watermark-polling approach in Project 1, including the replication-slot disk risk.
7. Kappa vs Lambda: you've built both and can say when each is right.
8. A soak test and a scaling table — evidence, not adjectives.

---

## 7. Stretch goals

- Rebuild one pipeline in **Flink** and compare latency, state handling and operational cost. Enormous differentiator.
- Add **Delta Live Tables / Lakeflow declarative pipelines** for one path and compare against hand-rolled Structured Streaming.
- Add an **online feature store** (Redis) for a fraud model, and a batch/stream consistency check.
- Add **geospatial** depth: H3 rings, zone dwell time, route deviation from expected path.
- Add **tiered alerting** with suppression/deduplication windows to avoid alert storms — real ops maturity.
