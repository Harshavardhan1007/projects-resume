# ARCHITECTURE — RetailPulse (Batch) & FleetSense (Streaming)

This document is the blueprint. It defines layers, contracts, schemas and the reasoning behind each choice. Build to this; deviate only with an ADR explaining why.

---

# Part A — Shared Foundations

## A.1 The lakehouse layering model (medallion + landing)

```
                 ┌──────────────────────────────────────────────────────────────┐
   SOURCES  ───► │  LANDING   raw bytes, immutable, source format, never edited │
                 │            s3://lake/landing/{source}/dt=YYYY-MM-DD/...       │
                 └───────────────────────────┬──────────────────────────────────┘
                                             │  parse, add lineage cols, no business logic
                 ┌───────────────────────────▼──────────────────────────────────┐
                 │  BRONZE    Delta, append-only, 1:1 with source, schema logged │
                 │            + _ingest_ts _source_file _batch_id _row_hash      │
                 └───────────────────────────┬──────────────────────────────────┘
                                             │  clean, type, dedupe, conform, quarantine
                 ┌───────────────────────────▼──────────────────────────────────┐
                 │  SILVER    Delta, deduped, typed, conformed entities, SCD2    │
                 │            + QUARANTINE tables (rejected rows + reason codes) │
                 └───────────────────────────┬──────────────────────────────────┘
                                             │  model to business grain
                 ┌───────────────────────────▼──────────────────────────────────┐
                 │  GOLD      Star schema facts/dims, aggregates, feature tables │
                 └───────────────────────────┬──────────────────────────────────┘
                                             │  COPY INTO / Snowpipe
                 ┌───────────────────────────▼──────────────────────────────────┐
                 │  SNOWFLAKE  RAW ─► STAGING ─► INTERMEDIATE ─► MARTS  (dbt)    │
                 └───────────────────────────┬──────────────────────────────────┘
                                             │
                                     Streamlit / BI / ML feature consumption
```

**Why a landing zone separate from bronze?** Landing keeps the *original bytes* so you can reprocess after a parsing bug without re-pulling from a source that may no longer have the data. Bronze is already parsed into Delta. Many teams collapse these; be able to argue both ways.

**Why not go straight from lake to Snowflake?** Because unstructured and semi-structured processing (PDF parsing, NLP, nested JSON explosion, image metadata) belongs in Spark, and because storing 100 GB of raw in Snowflake is expensive compute-coupled storage. The lake is the cheap system of record; the warehouse holds curated, query-optimised marts. This is the *lakehouse* argument — know it cold.

## A.2 File format decision matrix

| Format | Where used | Why |
|---|---|---|
| **CSV / TSV** | Landing only (supplier feeds) | Universal, human-readable, but no types, no compression, no schema, slow. Never a storage format. |
| **Fixed-width** | Landing (legacy inventory extract) | Forces you to write a positional parser — a real-world skill and a good interview story. |
| **Excel (.xlsx)** | Landing (promo calendar) | Business users send these. Parse with `openpyxl` on the driver, then distribute. |
| **XML** | Landing (legacy ERP extract) | `spark-xml`; tests your handling of nested/repeated elements. |
| **JSON / JSONL (gzip)** | Landing (clickstream, API responses) | Semi-structured, nested; drives schema-on-read, `explode`, and `_corrupt_record` handling. |
| **Avro** | Landing (mainframe extract), and **all Kafka topics** | Row-oriented, compact, schema embedded/registered, excellent evolution rules. Best for *write-heavy streaming*. |
| **Parquet** | Bronze/Silver/Gold physical files | Columnar, predicate pushdown, column pruning, dictionary + RLE encoding, ~5–10x smaller than CSV. Best for *read-heavy analytics*. |
| **ORC** | One source, for comparison | Similar to Parquet, better in the Hive ecosystem; know that Parquet won broadly. |
| **Delta (Parquet + `_delta_log`)** | All lakehouse tables | Adds ACID, MERGE, time travel, schema enforcement/evolution, CDF, OPTIMIZE/Z-order. |
| **PDF** | Landing (supplier invoices) | Unstructured → text extraction → entity parsing → structured facts. Real unstructured pipeline. |
| **Plain text / chat logs** | Landing (reviews, support chat) | NLP: sentiment, keyword, embedding. |
| **JPEG + EXIF** | Landing (product images) | Metadata-only extraction; demonstrates binary file handling with `binaryFile` source. |

**Interview line:** "Row formats (Avro) for write-heavy ingest and schema evolution; columnar (Parquet) for read-heavy analytics; Delta on top for transactionality. Compression: Snappy for speed, ZSTD for cold archival — I benchmarked both."

## A.3 Partitioning strategy (both projects)

- Partition by **low-cardinality, always-filtered** columns: `dt` (date), sometimes `region`.
- **Never** partition by `customer_id`, `order_id`, or anything high-cardinality → millions of tiny files, catastrophic metadata overhead.
- Target file size **128 MB – 1 GB**. Use `OPTIMIZE` / auto-compaction, and `repartition`/`coalesce` before write.
- Use **Z-ORDER** (or Liquid Clustering, if available) on high-cardinality *filter/join* columns like `product_id`, `store_id`.
- Rule of thumb: don't partition a table smaller than ~1 GB at all.

## A.4 Data quality architecture

Three tiers — know why you need all three:

1. **Contract / schema validation at bronze** — does the payload match the registered schema? Fail → quarantine with `reason_code`.
2. **Business rules at silver** (Great Expectations / Soda) — nullability, ranges, referential integrity, uniqueness, allowed values. Severity levels: `warn` (log), `error` (quarantine row), `fatal` (halt DAG).
3. **Warehouse tests at gold** (dbt) — `unique`, `not_null`, `relationships`, `accepted_values`, `dbt_utils` (expression_is_true, recency), plus custom singular tests for reconciliation (source count == mart count).

Plus **anomaly detection** on metadata: row count vs 7-day rolling median, null-rate drift, distribution shift, freshness SLA. This is what catches **silent failures** — the thing that separates a senior candidate.

## A.5 Orchestration principles

- Every task is **idempotent** and parameterised by `logical_date` (never `now()`).
- **Sensors are deferrable** (`reschedule` / triggerer) so they don't occupy worker slots.
- **Dynamic task mapping** over a YAML source registry — adding a source is a config change, not a code change.
- **TaskGroups** per source/domain for a readable graph.
- **Datasets/Assets** to trigger downstream DAGs on data availability, not on a clock.
- Retries with exponential backoff; `on_failure_callback` → Slack; `sla_miss_callback` → alert.
- A separate, parameterised **backfill DAG** with `max_active_runs` capped so a 5-year backfill doesn't nuke the warehouse.
- Secrets from a backend (env/Vault), never in DAG code.

---

# Part B — Project 1: RetailPulse (Batch)

## B.1 Business context

An omnichannel retailer (500 stores + e-commerce) is losing margin on both ends: stockouts on fast movers and dead stock on slow movers. Merchandising, supply chain, and CX each have their own spreadsheet. The pipeline must produce one governed source of truth.

**Consumer questions to answer:**
1. Which SKU/store combinations will stock out in the next 7 days? (stockout risk score)
2. Which suppliers miss promised lead times, and what does it cost us? (SLA scorecard)
3. Which customers are at churn risk, and what's their value? (RFM + CLV)
4. Do product-quality complaints in reviews predict returns? (sentiment → returns correlation)
5. What drives demand — promo, weather, holiday, price? (feature table for forecasting)

## B.2 System architecture

```
┌─────────────────────── SOURCES ────────────────────────┐
│ Postgres OLTP  ── JDBC incremental (watermark) ──┐     │
│ Postgres OLTP  ── Debezium CDC (WAL) ────────────┤     │
│ REST APIs (weather/holiday/FX/FRED) ─────────────┤     │
│ SFTP supplier drop (CSV, fixed-width, XLSX) ─────┤     │
│ Clickstream JSONL.gz object dumps ───────────────┤     │
│ Legacy ERP export (XML, Avro, ORC) ──────────────┤     │
│ Review corpus (JSONL text) ──────────────────────┤     │
│ Supplier invoices (PDF) ─────────────────────────┤     │
│ Product images (JPEG/EXIF) ──────────────────────┘     │
└──────────────────────────┬─────────────────────────────┘
                           ▼
              ┌───────────────────────────┐
              │  AIRFLOW  (orchestration) │  dynamic task mapping over source registry
              └────────────┬──────────────┘
                           ▼
        ┌──────────── MinIO / R2  (S3A) ──────────────┐
        │ landing → bronze → silver → gold  (Delta)   │
        │      ▲ Spark on Databricks / local cluster  │
        │      ├ quarantine tables                    │
        │      └ Great Expectations / Soda gates      │
        └───────────────────┬─────────────────────────┘
                            ▼  COPY INTO from external stage
              ┌──────────────────────────────┐
              │ SNOWFLAKE  RAW → STG → MARTS │  ◄── dbt Core (models, snapshots, tests, docs)
              └───────────────┬──────────────┘
                              ▼
                    ┌───────────────────┐
                    │ STREAMLIT app     │  exec KPIs, stockout risk, supplier SLA, RFM
                    └───────────────────┘
```

## B.3 Where the data comes from

| # | Source | Real dataset / API | Format | Ingest pattern | Volume target |
|---|---|---|---|---|---|
| 1 | OLTP orders/customers/products | **Olist Brazilian E-Commerce** (Kaggle, 9 real relational tables) loaded into Postgres, then amplified with Faker | Relational | JDBC incremental on `updated_at` watermark + partitioned reads | 100M+ order lines after amplification |
| 2 | OLTP change stream | Same Postgres, `wal_level=logical` | Debezium JSON envelope | CDC → landing | continuous |
| 3 | Weather | **Open-Meteo** historical + forecast (keyless) | JSON | Airflow API task, per store lat/long, per day | 500 stores × 3 yrs |
| 4 | Holidays | **Nager.Date** (keyless) | JSON | Annual pull | small |
| 5 | FX / macro | **exchangerate.host**, **FRED** (free key) | JSON/CSV | Daily pull | small |
| 6 | Supplier catalog + shipments | Generated to SFTP | CSV + fixed-width + XLSX | SFTP sensor → landing | 10–50M rows |
| 7 | Clickstream | Generated (or **Retailrocket** / **Taobao User Behavior** on Kaggle) | nested JSONL.gz | Object drop → schema-on-read | 200M+ events |
| 8 | Legacy ERP inventory | Generated | XML + Avro + ORC | Batch file | 20M rows |
| 9 | Product reviews | **Amazon Reviews 2023** (McAuley Lab, UCSD — tens of GB, free) | JSONL text | Bulk + incremental | 10–50M reviews |
| 10 | Supplier invoices | Generated PDFs (ReportLab) | PDF | Text extraction → structured | 50k docs |
| 11 | Product images | Any open product image set | JPEG | `binaryFile` → EXIF/metadata only | 100k files |

> Use real data for shape and realism; use a seeded generator to reach big-data volume. Document the ratio honestly in your README — "150M synthetic rows modelled on the Olist distribution" is credible; claiming real 150M rows is not.

## B.4 Data lake schema design

### Landing
```
landing/{source_system}/{entity}/ingest_dt=YYYY-MM-DD/run_id={uuid}/part-*.{ext}
                                 └─ plus _MANIFEST.json  (file list, sizes, sha256, source watermark)
```
Immutable. Write-once. Lifecycle rule to cold storage after 90 days.

### Bronze
One Delta table per source entity. Schema = source schema + lineage columns:

| Column | Type | Purpose |
|---|---|---|
| `_ingest_ts` | timestamp | when we landed it |
| `_source_file` | string | file provenance (`input_file_name()`) |
| `_batch_id` | string | Airflow run id — enables surgical delete + reload |
| `_row_hash` | string | sha256 of business columns — dedupe key |
| `_schema_version` | int | which contract version parsed it |
| `_is_corrupt` | boolean | routed from `_corrupt_record` |

Partitioned by `ingest_dt`. Append-only. **Never update bronze** — it's your replay source.

### Silver
Cleansed, deduped, conformed **business entities** (not source tables):
`silver.customer`, `silver.product`, `silver.store`, `silver.supplier`, `silver.order`, `silver.order_line`, `silver.inventory_snapshot`, `silver.shipment`, `silver.clickstream_event`, `silver.review`, `silver.weather_daily`, `silver.invoice_line`.

Rules:
- Dedupe with a window: `ROW_NUMBER() OVER (PARTITION BY natural_key ORDER BY event_ts DESC, _ingest_ts DESC) = 1`.
- Standardise types, units, currencies (convert to a single reporting currency using the FX table — a nice modelling detail), trim/normalise strings, standardise addresses.
- Enforce nullability + referential integrity; violations → `silver.quarantine_{entity}` with `reason_code`, `raw_payload`, `_batch_id`.
- **SCD2** on `customer`, `product`, `supplier`, `store` via Delta `MERGE`.

### Gold — Kimball star schema

**Dimensions**

| Table | Type | Key columns | Notes |
|---|---|---|---|
| `dim_date` | static, generated | `date_key` (YYYYMMDD int) | fiscal periods, holiday flags, is_weekend, week/month/quarter |
| `dim_customer` | SCD2 | `customer_sk`, `customer_id`, `valid_from`, `valid_to`, `is_current` | segment, geography, acquisition channel |
| `dim_product` | SCD2 | `product_sk`, `sku`, hierarchy | category hierarchy, brand, cost, list price (price changes ⇒ new version) |
| `dim_store` | SCD2 | `store_sk` | format, region, lat/long (joins to weather) |
| `dim_supplier` | SCD2 | `supplier_sk` | promised lead time, tier |
| `dim_promotion` | SCD1 | `promotion_sk` | mechanic, discount %, date range |
| `dim_channel` | SCD1 | `channel_sk` | store / web / app / marketplace |
| `dim_junk_order_flags` | junk | `order_flag_sk` | gift-wrap, is_return, payment_type — collapses low-cardinality flags |
| `bridge_product_category` | bridge | `product_sk`, `category_sk`, `weight` | many-to-many hierarchy |

**Facts**

| Table | Fact type | Grain | Key measures |
|---|---|---|---|
| `fct_order_line` | Transaction | one row per order line item | qty, gross_amt, discount_amt, net_amt, cogs, margin |
| `fct_inventory_daily` | Periodic snapshot | one row per SKU × store × day | on_hand, on_order, days_of_cover, stockout_flag |
| `fct_shipment` | **Accumulating snapshot** | one row per shipment, updated as it progresses | created_ts, picked_ts, shipped_ts, delivered_ts + lag columns |
| `fct_clickstream_session` | Transaction (sessionised) | one row per session | page_views, dwell, add_to_cart, converted |
| `fct_review` | Transaction | one row per review | rating, sentiment_score, aspect flags |
| `fct_price_change` | Transaction | one row per price change | old_price, new_price, pct_change |
| `fct_customer_no_purchase` | **Factless** | customer × campaign exposure | measures coverage / non-events |
| `agg_daily_store_product` | Aggregate | day × store × product | pre-aggregated for dashboard speed |
| `feat_demand_daily` | Feature table | SKU × store × day | lags, rolling means, promo/weather/holiday features |

Why these three fact *types* matter: interviewers explicitly probe transaction vs periodic snapshot vs accumulating snapshot, plus factless facts. Having one of each in your project makes the answer effortless.

**Surrogate keys:** integer or hash-based `_sk` generated in the warehouse/dbt, never the source natural key. Facts store `_sk`. Reserve `-1` for "Unknown" so late-arriving dimension members never break a join.

## B.5 Snowflake warehouse design

```
DB: RAW        schema per source        ← COPY INTO from external stage (gold Delta/Parquet)
DB: ANALYTICS  schema STAGING           ← dbt views: rename, cast, light cleanup, 1:1 with RAW
               schema INTERMEDIATE      ← dbt ephemeral/tables: joins, business logic, dedupe
               schema MARTS             ← dbt tables/incremental: dim_*, fct_*, agg_*
               schema SNAPSHOTS         ← dbt snapshots (SCD2 in the warehouse)
DB: UTIL       schema OPS               ← run logs, DQ results, reconciliation, cost tracking
```

- **Warehouses:** `WH_LOAD_XS` (ingest), `WH_TRANSFORM_S` (dbt), `WH_BI_XS` (Streamlit). Separate so a heavy transform never starves the dashboard, and so cost is attributable per workload. `AUTO_SUSPEND=60`, `AUTO_RESUME=TRUE`, resource monitors.
- **RBAC:** roles `LOADER`, `TRANSFORMER`, `REPORTER`; grant to roles, never users; future grants on schemas.
- **Clustering keys:** only on large facts, on the actual filter column (usually `date_key`). Micro-partitions handle most of it — over-clustering wastes credits.
- **Semi-structured:** land raw API payloads in a `VARIANT` column, flatten with `LATERAL FLATTEN`. Good talking point vs Spark-side flattening.
- **Streams + Tasks** for one incremental path so you can compare Snowflake-native CDC against Airflow-driven orchestration.

## B.6 dbt project design

```
models/
  staging/       stg_<source>__<entity>.sql     materialized: view;  1:1, renamed, typed
    _sources.yml   freshness thresholds, loaded_at_field
    _models.yml    tests + descriptions
  intermediate/  int_<domain>__<verb>.sql       ephemeral or table; joins & business logic
  marts/
    core/        dim_*.sql  fct_*.sql           table / incremental
    finance/     margin, supplier_cost
    marketing/   rfm, cohort_retention
    supply/      stockout_risk, supplier_sla
snapshots/       snap_customer.sql etc.         strategy: timestamp or check → SCD2
macros/          generate_surrogate_key, cents_to_currency, grant_select, audit_columns
tests/           singular tests: reconciliation, margin_never_negative, no_orphan_facts
seeds/           country codes, category mapping, holiday overrides
exposures.yml    declares the Streamlit dashboard → lineage to the consumer
```

**Incremental strategy:** `merge` on surrogate key with `incremental_strategy='merge'`, `unique_key`, and an `is_incremental()` filter on a lookback window (e.g. last 3 days) to catch late-arriving rows. Add `on_schema_change='append_new_columns'`. Full-refresh weekly.

## B.7 Streamlit dashboard design

Pages: **Executive KPIs** (revenue, margin, GMROI, trend + WoW), **Stockout Risk** (SKU×store table with risk score, filterable, drill-through), **Supplier Scorecard** (on-time %, lead-time variance, cost of delay), **Customer 360** (RFM grid, cohort retention heatmap, CLV), **Product Voice** (review sentiment vs return rate scatter), **Pipeline Health** (freshness, row counts, DQ pass rate, last run status — reading from `UTIL.OPS`).

Design notes: cache with `@st.cache_data(ttl=...)`; query pre-aggregated `agg_*` / mart tables, never raw facts; push filters into SQL, don't pull and filter in pandas; connect via `st.connection("snowflake")`.

---

# Part C — Project 2: FleetSense (Streaming)

## C.1 Business context

A delivery/ride-hailing fleet operations team needs, within seconds:
1. **ETA breach alerts** — trips trending to miss promised delivery time.
2. **Fraud detection** — GPS spoofing (teleport / impossible speed), trip collusion (same driver+customer loops), cancel-after-arrival abuse, idle-but-earning.
3. **Demand vs supply by geo-zone** — surge signal per H3 hex per minute.
4. **Live SLA + driver quality** — support-chat sentiment spikes tied to zones/drivers.

## C.2 System architecture

```
 PRODUCERS                    LOG                    STREAM PROCESSING                 SERVING
┌──────────────────┐   ┌────────────────────┐   ┌─────────────────────────┐   ┌──────────────────┐
│ GPS simulator    │──►│ gps.pings   (Avro) │   │ Spark Structured        │   │ Delta gold       │
│ Trip lifecycle   │──►│ trip.events (JSON) │   │ Streaming               │──►│ (lake, history)  │
│ Debezium ← PG    │──►│ cdc.drivers/orders │──►│  bronze  → silver → gold│   ├──────────────────┤
│ Weather poller   │──►│ ext.weather        │   │  watermark, dedupe,     │──►│ Postgres/Redis   │
│ Support chat sim │──►│ support.messages   │   │  stream-static join,    │   │ (low-latency)    │
└──────────────────┘   ├────────────────────┤   │  stream-stream join,    │   ├──────────────────┤
   Schema Registry ───►│ contracts (Avro)   │   │  session windows,       │──►│ Snowflake        │
                       ├────────────────────┤   │  flatMapGroupsWithState │   │ (analytics)      │
                       │ *.dlq  topics      │◄──│  exactly-once foreachBatch  ├──────────────────┤
                       │ alerts.fraud/eta   │◄──│                         │──►│ alerts → Slack   │
                       └────────────────────┘   └───────────┬─────────────┘   └──────────────────┘
                                                            │
                       Prometheus/Grafana ◄──── metrics ────┘        Streamlit live ops dashboard
```

## C.3 Topics and contracts

| Topic | Format | Key | Partitions | Retention | Rate |
|---|---|---|---|---|---|
| `gps.pings` | Avro (Registry) | `driver_id` | 12 | 24h | 5–20k/s |
| `trip.events` | JSON → Avro | `trip_id` | 6 | 7d | 500/s |
| `cdc.public.drivers` | Debezium JSON | PK | 3 | compacted | low |
| `cdc.public.orders` | Debezium JSON | PK | 6 | 7d | medium |
| `ext.weather` | JSON | `zone_id` | 3 | 7d | 1/min |
| `support.messages` | JSON (text body) | `ticket_id` | 3 | 7d | 50/s |
| `*.dlq` | JSON + error metadata | original key | 3 | 30d | — |
| `alerts.fraud`, `alerts.eta` | JSON | `entity_id` | 3 | 7d | — |

**Keying matters:** keying by `driver_id` guarantees per-driver ordering (needed for speed/teleport detection) but creates **partition skew** when a few drivers are hyperactive — that's your skew story. Fix by composite key `driver_id + bucket` where ordering allows, or by increasing partitions.

**Schema evolution policy:** `BACKWARD` compatibility on Registry. Adding an optional field with a default is safe; removing a required field or changing a type is not. Producers must fail fast on registration errors — never on the consumer at 3 am.

## C.4 Streaming layer design

### Bronze (per topic)
Read from Kafka with `startingOffsets` (`earliest` for first run, checkpoint-driven after), `maxOffsetsPerTrigger` for backpressure, `failOnDataLoss=false` only if you've reasoned about it. Persist the **raw value** plus `topic, partition, offset, timestamp, _ingest_ts`. Append-only Delta. This is your replay source.

### Silver
- Deserialize (`from_avro` with Registry / `from_json` with an explicit schema — **never `inferSchema` on a stream**).
- Bad payload → DLQ topic + Delta quarantine, never crash the query.
- `withWatermark("event_ts", "10 minutes")` then `dropDuplicatesWithinWatermark(["event_id"])` — this bounds state, unlike plain `dropDuplicates` which grows unbounded.
- **Stream–static join** to `dim_driver`, `dim_vehicle`, `dim_zone` Delta tables (broadcast; refreshed each micro-batch).
- **Stream–stream join** `trip_started` ⟕ `trip_completed` with a time-interval condition + watermarks on both sides — required for state cleanup.
- Enrich: H3 hex from lat/long, distance from previous ping (haversine), implied speed, zone assignment.

### Gold
- **Tumbling window 1 min** per hex: demand (requests), supply (available drivers), surge ratio.
- **Sliding window 5 min / 1 min slide**: rolling ETA breach rate per zone.
- **Session window** per `trip_id` with a gap timeout: trip aggregation when no explicit end event arrives.
- **`flatMapGroupsWithState` (or `transformWithState`)** per driver: a trip state machine (`IDLE → ASSIGNED → EN_ROUTE → ARRIVED → COMPLETED`) holding last position/time, and emitting fraud events on rule violation. Set an explicit **state timeout** — unbounded state is the classic streaming outage.
- Fraud rules: implied speed > threshold (teleport), zero-movement while "en route", accuracy-radius anomaly, repeated driver↔customer pairing above baseline, cancel-after-arrival rate.
- Sentiment on `support.messages` (VADER or a small transformer via pandas UDF) → zone/driver sentiment gauge.

### Sinks — exactly-once discipline
- Delta: `foreachBatch` + `MERGE` on a deterministic idempotency key, plus the `batchId`-based idempotent-write pattern (`txnAppId`/`txnVersion`) so a retried micro-batch doesn't double-write.
- Serving store (Postgres/Redis): upsert by key — idempotent by construction.
- Snowflake: micro-batch → external stage → `COPY INTO` or Snowpipe; dedupe on load key.
- Alerts topic: at-least-once + downstream dedupe by `alert_id` (you *must not* miss an alert; a duplicate alert is tolerable — state that trade-off).

## C.5 Serving + dashboard

Streamlit live ops page auto-refreshing every 5–10 s off the serving store: live map of hexes with surge ratio, ETA breach leaderboard by zone, open fraud alerts with drill-down to the ping trail, throughput/lag panel, driver quality from chat sentiment. Snowflake powers the historical tab (yesterday vs today, weekly fraud trend).

## C.6 Observability

Emit from `StreamingQueryListener`: `inputRowsPerSecond`, `processedRowsPerSecond`, `batchDuration`, `stateOperators.numRowsTotal`, watermark lag. Export to Prometheus, dashboard in Grafana. Alert when: consumer lag > N, processing rate < input rate for 3 consecutive batches (falling behind), state rows growing monotonically, DLQ rate > 0.1%, checkpoint write latency spikes.

---

# Part D — Cross-cutting: Robustness & Performance

## D.1 Failure scenarios you must build and demo

| Scenario | Inject it by | Expected behaviour |
|---|---|---|
| Source DB unavailable | stop the Postgres container mid-run | sensor timeout → retry w/ backoff → alert → no partial commit |
| Corrupt / malformed record | inject broken JSON, wrong Avro schema | quarantine/DLQ with reason code; run continues |
| Schema drift — additive | add a nullable column upstream | auto-merge schema, log a schema-change event |
| Schema drift — breaking | change a column type | fail fast at the contract gate, alert, quarantine batch |
| Duplicate file delivery | re-drop the same file | `_row_hash`/manifest dedupe → zero net change |
| Task killed mid-write | `docker kill` the Spark job | Delta transaction log ensures no partial table state; rerun is clean |
| Late-arriving data | backdate events beyond the watermark | counted into the correct window if within watermark, else routed to a late-data table (never silently dropped) |
| Late-arriving dimension | fact arrives before its dim member | joins to `-1 Unknown` key; a repair job re-keys once the dim lands |
| Out-of-order events | shuffle producer timestamps | event-time ordering + watermark handles it |
| Kafka broker down | stop the broker | producer retries with `acks=all`; consumer resumes from committed offset; no loss |
| Consumer lag explosion | 10x the producer rate | backpressure via `maxOffsetsPerTrigger`; lag alert; documented scale-out |
| Checkpoint corruption | delete/corrupt checkpoint dir | documented recovery: replay from Kafka offsets + idempotent sinks make it safe |
| State store blowup | remove state timeout | OOM reproduced, then fixed with TTL + watermark — *this is a great interview story* |
| Skew | one store/driver with 40% of volume | detect in Spark UI (one long task), fix with salting/AQE, show before/after |
| Backfill 3 years | run the backfill DAG | bounded concurrency, partition-scoped overwrite, no double-count |
| Silent failure — volume drop | ship 10% of usual rows | anomaly check on row count vs rolling median fires |
| Silent failure — all nulls | null out a column upstream | null-rate check fires |
| Timezone/DST bug | run across a DST boundary | UTC storage proves immunity |

Keep these in `tests/chaos/` with a one-command runner and a results table in the README. **Almost no candidate does this. It is the single strongest differentiator.**

## D.2 Performance tuning checklist

**Spark**
- Read the Spark UI: stage skew (max vs median task time), shuffle read/write bytes, spill to disk, GC time.
- Enable AQE (`adaptive.enabled`, `coalescePartitions`, `skewJoin.enabled`).
- Join strategy: broadcast dims under ~10–100 MB (`autoBroadcastJoinThreshold`, or an explicit hint); SortMergeJoin for large-large; bucketing if the same join repeats daily.
- Skew: salt the hot key (add `rand()*N` to the key, replicate the small side N times), or rely on AQE skew join.
- `spark.sql.shuffle.partitions` ≈ 2–3× total cores, tuned so each partition is ~100–200 MB.
- Column pruning + predicate pushdown: select only needed columns; filter before join; keep filters pushable (avoid wrapping partition columns in functions).
- Avoid Python UDFs → use built-ins or pandas/Arrow UDFs. Measure the difference and quote it.
- Cache only when a DataFrame is reused ≥2 times and fits memory; unpersist explicitly.
- Small files: `OPTIMIZE`, auto-compaction, `repartition` before write, target 128 MB–1 GB.
- `Z-ORDER` / liquid clustering on frequent filter columns; run `ANALYZE`/collect stats.
- Executor sizing: ~5 cores per executor, memory with overhead headroom; avoid one fat executor (GC) and avoid many tiny ones (shuffle overhead).

**Delta**
- `OPTIMIZE ... ZORDER BY`, `VACUUM` with a sane retention, deletion vectors for merge-heavy tables, Change Data Feed instead of full re-reads, `dataSkippingNumIndexedCols` for wide tables.

**Snowflake**
- Read the **Query Profile**: look for spilling to local/remote storage, exploding joins, poor pruning (`partitions scanned / total`).
- Right-size warehouses; scale *up* for a single heavy query, scale *out* (multi-cluster) for concurrency.
- Clustering keys only on big, filtered tables; watch `SYSTEM$CLUSTERING_INFORMATION`.
- Exploit result cache + warehouse cache; avoid `SELECT *`; prune with the clustering column in the `WHERE`.
- Materialized views / dbt incrementals instead of recomputing.
- Track cost with `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY`; attribute per dbt model via query tags.

**Streaming**
- Kafka partitions ≥ desired parallelism; producer `linger.ms` + `batch.size` + compression (`zstd`/`lz4`).
- Trigger interval tuned so batch duration < trigger interval (else you fall behind permanently).
- `maxOffsetsPerTrigger` for predictable batch size after a lag spike.
- RocksDB state store + changelog checkpointing for large state; bound state with watermarks and timeouts.
- Minimise shuffles in stateful stages; keep the number of shuffle partitions stable (changing it invalidates state layout).
- Sink batching — don't write per-record to Postgres.

## D.3 What to record for your resume

For every optimisation, log: **metric before → after, what you changed, why it worked.** Example table to keep in the project README:

| Change | Before | After | Mechanism |
|---|---|---|---|
| Broadcast `dim_product` | 14 min | 6 min | removed a 40 GB shuffle |
| Salt `store_id` on hot stores | 22 min (1 straggler task 18 min) | 7 min | balanced partition sizes |
| Z-ORDER on `(store_id, product_id)` | 9.2 GB scanned | 1.1 GB scanned | file-level data skipping |
| `merge` incremental vs full refresh | 31 credits/day | 8 credits/day | processed 3-day window only |
| RocksDB + state TTL | OOM at 40 min | stable 24h+ | bounded state |
