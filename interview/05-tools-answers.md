# Tools Deep Dive — Questions **With Answers**

Airflow · dbt · Kafka · Snowflake · Databricks/Delta · CDC/Debezium · Docker · Data Quality

---

# A. Apache Airflow

**A1. Explain Airflow's architecture.**
**Webserver** (UI/API), **Scheduler** (parses DAG files, evaluates dependencies and schedules, creates task instances), **Metadata database** (Postgres — the source of truth for DAG/task state), **Executor** (decides where tasks run), **Workers** (execute tasks), and since 2.2 a **Triggerer** (async process running deferrable operators). DAG files are Python, parsed on a loop — which is why heavy top-level code in a DAG file slows the entire scheduler.

**A2. Executors — which and when?**
`SequentialExecutor` (SQLite, dev only), `LocalExecutor` (subprocesses on one machine — fine up to a few hundred tasks), `CeleryExecutor` (distributed workers + Redis/RabbitMQ broker — mature, workers are long-lived), `KubernetesExecutor` (one pod per task — perfect isolation, per-task resources, no idle cost, but pod startup latency), `CeleryKubernetesExecutor` (hybrid: short tasks on Celery, heavy ones on K8s). For a modern deployment: KubernetesExecutor, with the caveat about startup latency for very short tasks.

**A3. What makes a good Airflow task?**
Idempotent, atomic, parameterised by `logical_date` (never `datetime.now()`), lightweight (delegates compute elsewhere), and stateless. **Airflow orchestrates; it does not compute.** Running a 100 GB Spark job inside an Airflow worker is the single most common design mistake — submit to a cluster instead.

**A4. `execution_date` / `logical_date`, `data_interval_start`, and catchup.**
A run scheduled for interval `[start, end)` fires **at the end** of the interval; `logical_date` (formerly `execution_date`) is the interval start. So a daily DAG for 2026-07-30 runs on 2026-07-31. Use `data_interval_start`/`data_interval_end` in templates — they're unambiguous. `catchup=True` backfills all missed intervals since `start_date`; set it deliberately, and cap with `max_active_runs` or you'll launch 500 concurrent runs and melt your warehouse.

**A5. XComs — and their limits.**
Cross-task communication via the metadata DB. Fine for small values (IDs, paths, counts). **Never** pass DataFrames — you'll bloat and slow the metadata DB. For large data, write to object storage and pass the path. Custom XCom backends (S3/GCS) exist for this. `xcom_pull` with TaskFlow API is cleaner than the classic operator style.

**A6. Sensors, poke vs reschedule, and deferrable operators.**
A sensor waits for a condition (file arrives, partition exists, external DAG completes). `mode="poke"` holds a worker slot the whole time — a fleet of poking sensors deadlocks your pool. `mode="reschedule"` releases the slot between checks. **Deferrable operators** (async, run on the Triggerer) are strictly better: they consume no worker slot at all while waiting. Convert any long wait to a deferrable operator and mention `ExternalTaskSensor` pitfalls (it depends on matching execution dates — a classic silent hang).

**A7. Dynamic task mapping.**
`.expand()` / `.partial()` generates tasks at runtime from a list — e.g. one ingestion task per source in your YAML registry. Prefer it over generating DAGs in a for-loop at parse time, which forces a re-parse cost and makes the UI unusable. Guardrail: `max_map_length` and downstream fan-in with `.expand` results.

**A8. Datasets / assets.**
Instead of `schedule="0 6 * * *"`, a DAG can declare `outlets=[Dataset("s3://lake/gold/fct_order_line")]` and a downstream DAG can `schedule=[that Dataset]`. This turns time-based coupling into data-based coupling — the downstream job runs when the data is actually ready, not when a clock says it should be. Say you used this between ingestion and transform DAGs.

**A9. How do you handle backfills safely?**
A dedicated, parameterised backfill DAG; `max_active_runs=1` or a small pool so you don't saturate the warehouse; chunked by date; idempotent tasks so a partial failure can be resumed; a dry-run mode that reports the row counts it *would* change; and separate compute (a different warehouse/cluster) so backfill never competes with the production SLA. Also: verify with a reconciliation query after, not just "no errors".

**A10. Retries, alerting, SLAs.**
`retries` with `retry_delay` and `retry_exponential_backoff`, `max_retry_delay`. Distinguish **retryable** (transient network, throttling) from **non-retryable** (schema violation, bad code) — retrying a data bug 5 times just delays the alert. `on_failure_callback` → Slack/PagerDuty with run context. `sla` per task + `sla_miss_callback` for "it's running but it's late". Add a "canary" final task that asserts the output actually exists and is non-empty.

**A11. Common Airflow anti-patterns.**
Top-level code that queries a database on every parse; passing big data through XCom; `datetime.now()` in DAG logic; one giant DAG with 500 tasks and no TaskGroups; business logic in the DAG file instead of importable modules; hard-coded credentials instead of Connections/Variables/secret backends; using Airflow as a compute engine; no `max_active_runs` on a catchup DAG.

**A12. Airflow vs Dagster vs Prefect.**
Airflow: task-centric, huge ecosystem, ubiquitous — the default answer for job ads. Dagster: asset-centric (you declare the data assets, not the tasks), strong typing, built-in data-quality checks, better local dev and testing. Prefect: Pythonic, dynamic-first, lighter operationally. Honest answer: "Dagster's asset model matches how I think about a lakehouse better, and Airflow has moved that direction with Datasets. I used Airflow because it's what the industry runs and I wanted the transferable skill."

---

# B. dbt

**B1. What is dbt and what does it *not* do?**
dbt is a transformation framework: you write `SELECT` statements, dbt handles DDL/DML, dependency ordering via `ref()`, materialisation, testing, documentation and lineage. It's **T** only — it does not extract or load, does not schedule (you need Airflow), and does not process data itself (the warehouse does all the compute).

**B2. Materialisations.**
- `view` — no storage, always fresh, compute cost at every query. Use for staging.
- `table` — full rebuild each run. Simple, always correct, expensive on big data.
- `incremental` — process only new/changed rows. The workhorse for large facts.
- `ephemeral` — inlined as a CTE into downstream models, no object created. Good for small reusable logic; makes debugging harder.
- `materialized_view` (warehouse-native) — incremental maintenance handled by the warehouse.

**B3. Incremental models — strategies and the correctness trap.**
Strategies: `append` (fast, no dedupe — only for immutable events), `merge` (upsert on `unique_key` — the default for most warehouses), `delete+insert` (delete the affected partitions then insert — good with a partition predicate), `insert_overwrite` (partition-level replace — best on BigQuery/Spark).

The trap: filtering `WHERE event_ts > (SELECT max(event_ts) FROM {{ this }})` silently drops **late-arriving data**. Fix: use a lookback window (`> max(event_ts) - interval '3 days'`) with a `merge` strategy so re-processed rows update rather than duplicate. Also set `on_schema_change` and schedule a periodic `--full-refresh`.

**B4. Snapshots.**
dbt's built-in SCD2. `strategy='timestamp'` uses an `updated_at` column; `strategy='check'` compares a list of columns (use when there's no reliable timestamp). Produces `dbt_valid_from`, `dbt_valid_to`, `dbt_scd_id`. Critical caveat: snapshots capture history **as dbt observes it** — if you run daily, you lose intra-day changes, and you can't reconstruct history you never captured. Run snapshots on the raw source, before any transformation, and run them at least as often as the business needs.

**B5. Tests.**
Generic: `unique`, `not_null`, `accepted_values`, `relationships`. Packages: `dbt_utils` (`expression_is_true`, `equal_rowcount`, `recency`, `at_least_one`, `unique_combination_of_columns`), `dbt_expectations` (distribution and statistical checks), `elementary` (anomaly detection + observability UI). **Singular tests** are just SQL files that must return zero rows — use these for reconciliation and business invariants (margin never negative, fact total matches source total).

Configure `severity: warn|error`, `error_if`/`warn_if` thresholds, and `store_failures: true` so failing rows land in a table you can inspect — much better than a red log line.

**B6. Sources, freshness, and exposures.**
`sources.yml` declares raw tables with `loaded_at_field` and `freshness: warn_after/error_after`; `dbt source freshness` becomes your SLA check. `exposures.yml` declares downstream consumers (your Streamlit dashboard) so lineage runs end-to-end and `dbt ls --select +exposure:dashboard` tells you exactly what feeds it.

**B7. What's in a good dbt project structure?**
`staging/` (one model per source table, views, renaming/casting only, `stg_<source>__<entity>`), `intermediate/` (`int_<domain>__<verb>`, business logic and joins, often ephemeral), `marts/` (`dim_`/`fct_`/`agg_`, materialised tables). One-to-one staging models, no `ref()` skipping layers, no `source()` outside staging. Macros for repeated logic; packages for reuse; `dbt_project.yml` configs by folder (e.g. all marts `+materialized: table`).

**B8. How do you make dbt runs cheap and fast?**
`dbt build --select state:modified+` using a stored manifest so CI only runs what changed and its children; `--defer` to production for unchanged upstream models; incremental models with lookbacks; `--threads` tuned to warehouse size; separate warehouses per model tier via `+snowflake_warehouse` config; query tags per model for cost attribution; avoid `ephemeral` chains that produce monstrous single queries.

**B9. dbt in CI/CD.**
On PR: `dbt parse` → `sqlfluff lint` → `dbt build --select state:modified+ --defer --state ./prod-manifest` against a PR-specific schema → post test results → drop the schema on merge. On merge: deploy the manifest artifact. This is called **Slim CI** and mentioning it by name is a strong signal.

**B10. What are dbt's real limitations?**
No row-level lineage, no orchestration, SQL-only (Python models are limited), tests run *after* the load (detection not prevention), incremental correctness is your responsibility, and it encourages a proliferation of models that nobody deletes. Also: it doesn't manage your semantic/metric definitions well without the Semantic Layer, so metric logic tends to get duplicated in BI tools.

---

# C. Kafka

**C1. Core concepts.**
A **topic** is a named log, split into **partitions**; each partition is an ordered, immutable, append-only sequence with monotonically increasing **offsets**. Ordering is guaranteed **only within a partition**. **Producers** choose a partition (by key hash, or round-robin if no key). **Consumers** in a **consumer group** each own a disjoint set of partitions — parallelism is capped at the partition count. **Brokers** store partitions; each partition has a **leader** and **followers**, with the **ISR** (in-sync replicas) set determining durability.

**C2. Delivery semantics.**
- *At-most-once*: commit offset before processing — fast, loses data on failure.
- *At-least-once*: process then commit — the default; duplicates on retry.
- *Exactly-once*: within Kafka, via the idempotent producer (`enable.idempotence=true`, dedupe by producer id + sequence number) plus transactions spanning consume-process-produce, and `isolation.level=read_committed` on the consumer. **End-to-end** exactly-once to an external system requires either a transactional sink or an idempotent sink — say this clearly, it's the question they're actually testing.

**C3. Durability configuration.**
`acks=0` (fire and forget), `acks=1` (leader only — data loss if the leader dies before replication), `acks=all` + `min.insync.replicas=2` with `replication.factor=3` (survives one broker loss). `unclean.leader.election.enable=false` — otherwise an out-of-sync replica can become leader and silently truncate data. `retries` + `max.in.flight.requests.per.connection<=5` with idempotence to preserve ordering.

**C4. How do you choose partition count?**
Target throughput ÷ per-partition throughput, with headroom; consider maximum consumer parallelism (you can't have more useful consumers than partitions) and key cardinality. More partitions = more parallelism but more open file handles, more leader elections, longer rebalances, and more end-to-end latency. You can increase partitions but **never decrease** them — and increasing changes the key→partition mapping, breaking per-key ordering for existing keys. That last point is the one interviewers look for.

**C5. Retention, compaction, and when to use each.**
`cleanup.policy=delete` with `retention.ms`/`retention.bytes` — time/size-based, for event streams. `cleanup.policy=compact` — keeps the latest value per key forever, for changelog/state topics (a CDC snapshot of a table, or a reference dimension). Compacted topics need a tombstone (null value) to represent deletes. You can use `compact,delete` together.

**C6. Consumer groups and rebalancing.**
When a consumer joins/leaves/dies, the group coordinator reassigns partitions. Eager rebalancing stops everything ("stop-the-world"); **cooperative sticky** rebalancing moves only the partitions that need to move. Tune `session.timeout.ms`, `heartbeat.interval.ms`, and `max.poll.interval.ms` — the classic bug is a consumer that takes too long to process a batch, misses `max.poll.interval.ms`, is declared dead, triggers a rebalance, and the whole group thrashes. Fix by reducing `max.poll.records` or doing the work asynchronously.

**C7. Schema Registry and compatibility modes.**
BACKWARD (new schema can read old data — the default; allows adding optional fields and deleting fields), FORWARD (old schema can read new data — allows adding fields and deleting optional ones), FULL (both), NONE. Practical rule: use BACKWARD, always give new fields defaults, never rename (that's a delete + add), never change a type. Enforce it in the producer's CI so breakage happens at build time, not at 3 am.

**C8. Kafka vs Pulsar vs Kinesis vs RabbitMQ vs SQS.**
Kafka: the standard, huge ecosystem, replay, high throughput. Pulsar: separates compute and storage (BookKeeper), native multi-tenancy and tiered storage, geo-replication — technically elegant, smaller ecosystem. Kinesis: managed AWS, simpler, but shard management and 7-day max retention. RabbitMQ/SQS: **queues**, not logs — messages are consumed and removed, no replay, no multiple independent consumer groups over the same data. If someone asks "why not SQS", the answer is replay and fan-out.

**C9. What is consumer lag and how do you act on it?**
Lag = latest offset − committed offset, per partition. Rising lag means consumers are slower than producers. Diagnose: is it all partitions (undersized consumers / slow downstream) or one partition (key skew / a poison message causing retries)? Fixes: scale consumers up to the partition count, then increase partitions; batch and parallelise downstream writes; add backpressure upstream; move heavy work off the consume path. Always alert on **lag trend**, not just an absolute threshold.

**C10. Kafka Connect and when you'd use it.**
A framework for source/sink connectors running as a distributed cluster with offset management, scaling, and dead-letter queue support built in. Use it for standard integrations (Debezium CDC, S3 sink, JDBC) so you're not maintaining bespoke code. Write custom Spark/Flink consumers only when you need real transformation logic.

---

# D. Snowflake

**D1. Architecture.**
Three decoupled layers: **cloud services** (authentication, metadata, query optimisation, transaction management, result cache), **compute** (virtual warehouses — independent MPP clusters that can be sized and suspended independently), and **storage** (columnar, compressed, immutable **micro-partitions** of ~50–500 MB uncompressed in cloud object storage). Decoupling is the whole point: many warehouses read the same data with no contention, and you pay compute per second only while running.

**D2. Micro-partitions and pruning.**
Snowflake automatically partitions data into micro-partitions as it's loaded, storing per-partition metadata (min/max per column, distinct counts, null counts). Queries prune partitions using that metadata — no indexes needed. Load order therefore matters: data loaded in date order naturally prunes well on date.

**D3. Clustering keys — when and how?**
Only for large tables (multi-TB) where natural load order doesn't match the query filter. Choose low-to-medium cardinality columns in the order they're filtered; check `SYSTEM$CLUSTERING_INFORMATION` for overlap/depth. Automatic clustering incurs ongoing credits — so it must be justified by query savings. Over-clustering a small or well-ordered table burns money for nothing.

**D4. Caching layers.**
(1) **Result cache** — identical query text, same role, underlying data unchanged, 24 h: returns instantly at zero compute. (2) **Warehouse (local disk) cache** — data cached on the warehouse's SSDs; lost on suspend, which is the argument against aggressive `AUTO_SUSPEND` for interactive workloads. (3) **Metadata cache** — `COUNT(*)`, min/max answered from metadata without compute.

**D5. Warehouse sizing — scale up vs scale out.**
**Scale up** (XS→S→M, each step doubles compute and cost) for a single slow query, especially one spilling to storage. **Scale out** (multi-cluster warehouse, min/max clusters) for **concurrency** — many users queuing. A bigger warehouse doesn't make a badly-written query good; it just makes it expensive faster. Always start XS, measure, and step up only if the query time halves (near-linear scaling) — if it doesn't halve, the bottleneck is elsewhere.

**D6. Reading a Query Profile.**
Look at: the most expensive node by % of execution time; **Partitions scanned / partitions total** (poor pruning if it's near 100% with a selective filter); **Bytes spilled to local/remote storage** (memory pressure → scale up); an exploding join (rows out ≫ rows in → bad join key or fan-out); `TableScan` with no pruning; and queuing time (concurrency problem, not query problem).

**D7. Time travel, fail-safe, zero-copy clone.**
**Time travel** (0–90 days by edition) lets you query `AT(TIMESTAMP => ...)` or `BEFORE(STATEMENT => ...)` and `UNDROP` objects. **Fail-safe** is an additional 7 days recoverable only by Snowflake support — you can't query it, and it costs storage. **Zero-copy clone** creates a metadata-only copy of a table/schema/database instantly at no storage cost until data diverges — the killer feature for creating a full prod-like dev environment or a pre-deployment safety snapshot.

**D8. Streams and Tasks.**
A **stream** is a change-tracking object over a table, exposing inserted/updated/deleted rows since the last consumption (with `METADATA$ACTION`, `METADATA$ISUPDATE`). Consuming it in a DML statement advances its offset. A **task** is a scheduled or DAG-chained SQL execution, often triggered `WHEN SYSTEM$STREAM_HAS_DATA(...)`. Together they give native incremental processing without an external orchestrator — good for simple, warehouse-local pipelines; less good when you need cross-system dependencies (that's Airflow's job).

**D9. Loading data — COPY, Snowpipe, external tables.**
`COPY INTO` from an external stage — bulk, warehouse compute, tracks loaded files for 64 days (which gives you load idempotency). **Snowpipe** — serverless, event-driven micro-batch continuous load, billed per-file-ish; best for frequent small files. **External tables / Iceberg tables** — query files in place with no load; cheaper storage, slower queries; good for cold or rarely queried data.

**D10. Semi-structured data.**
`VARIANT` stores JSON/Avro/XML; Snowflake internally shreds repeated paths into columnar sub-columns so `payload:user.id::string` is efficient. `LATERAL FLATTEN` explodes arrays into rows. Approach: land raw payloads in `VARIANT` for lossless replay, then materialise the fields you actually use into typed columns for performance and contract clarity.

**D11. How would you cut a Snowflake bill by 30%?**
Measure first with `ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY` and `QUERY_HISTORY` (find the top 20 queries by credits). Then: `AUTO_SUSPEND=60` and `AUTO_RESUME`; right-size warehouses down and test; separate workloads onto separate warehouses so one bad query doesn't force everyone onto an XL; convert full-refresh models to incremental; kill `SELECT *` and unbounded scans; add clustering only where it pays for itself; use result cache by standardising query text; set resource monitors with hard limits; drop or archive unused tables; shorten time-travel retention on huge staging tables; use transient tables for reproducible staging data (no fail-safe storage cost).

**D12. Snowflake vs BigQuery vs Redshift vs Databricks SQL.**
Snowflake: warehouse-sized compute, per-second billing, best-in-class ease and cloning. BigQuery: fully serverless, per-byte-scanned (or slots), no cluster to size, excellent for spiky workloads; cost surprises come from scanning. Redshift: coupled-ish (RA3 decouples storage), needs distribution/sort key design, cheaper at steady high utilisation. Databricks SQL: lakehouse-native, same data as your Spark jobs, no copy — strongest when the lake is already your source of truth. The real answer is workload shape + existing ecosystem + team skills.

---

# E. Databricks & Delta (see also `03-spark-internals-answers.md` Q28–30)

**E1. What does Databricks add on top of Spark?**
Managed clusters + autoscaling, an optimised runtime (including **Photon**, a vectorised C++ engine for SQL/DataFrame ops), Delta Lake, **Unity Catalog** (cross-workspace governance: catalogs/schemas/tables, lineage, column masks, row filters, audit), Workflows/Jobs orchestration, Delta Live Tables / declarative pipelines, notebooks and SQL warehouses, and MLflow.

**E2. Unity Catalog — why does it matter?**
It replaces per-workspace Hive metastores with a central, three-level namespace (`catalog.schema.table`), centralised RBAC and grants, **automatic column- and table-level lineage**, dynamic views, column masking and row filters, external locations with credential vending, and audit logs. Governance answer for "how do you control PII across teams".

**E3. Job clusters vs all-purpose clusters.**
Job clusters spin up for a job and terminate after — cheaper DBU rate and full isolation; use for scheduled pipelines. All-purpose clusters stay up for interactive development — more expensive, shared. A large chunk of real Databricks overspend is production jobs running on all-purpose clusters.

**E4. Delta Live Tables / declarative pipelines — worth it?**
You declare tables and expectations; the framework handles dependency resolution, incremental processing, checkpointing, retries, and data quality (`EXPECT ... ON VIOLATION DROP/FAIL`). Pros: far less boilerplate, built-in quality and lineage. Cons: less control, framework lock-in, harder to unit test, and cost can surprise. Good answer: "I hand-rolled Structured Streaming to demonstrate I understand the mechanics, and built one path in DLT to compare."

**E5. Autoloader — what problem does it solve?**
Incremental file ingestion from object storage without listing the whole directory: it tracks processed files in RocksDB (`cloudFiles`), supports notification-based discovery for very large directories, and handles schema inference/evolution with a rescued-data column. It solves the "which files are new" problem that everyone otherwise reimplements badly with timestamps.

---

# F. CDC & Debezium

**F1. Query-based CDC vs log-based CDC.**
Query-based polls `WHERE updated_at > watermark`: simple, no DB privileges needed, but it **misses hard deletes**, misses intermediate states between polls, depends on the source maintaining `updated_at` correctly, and adds load to the source. Log-based reads the transaction log (Postgres WAL, MySQL binlog, Oracle redo): captures every change including deletes and intermediate values, near-zero source load, ordered — but needs elevated privileges, adds operational components, and has real failure modes.

**F2. How does Debezium work on Postgres?**
It creates a **publication** (which tables) and a **logical replication slot**, takes an initial consistent **snapshot** of the tables, then streams subsequent WAL changes as events with `before`/`after` payloads plus operation type (`c/u/d/r`) and source metadata (LSN, txid, timestamp).

**F3. The Debezium failure modes you must name.**
- **Replication slot disk growth**: if the consumer stops, Postgres retains WAL for the slot until the disk fills and the database dies. Monitor slot lag; alert aggressively.
- **Snapshot cost**: the initial snapshot of a huge table can lock/slow the source; use incremental snapshots.
- **Schema changes**: DDL on the source needs handling; the connector emits schema change events.
- **TOAST columns**: unchanged large values are not included in the update payload (they appear as a placeholder) unless `REPLICA IDENTITY FULL` is set — which has its own WAL cost. This detail is a strong senior signal.
- **`REPLICA IDENTITY`**: without it set correctly, delete events carry only the primary key.
- **Duplicates on restart**: Debezium is at-least-once — downstream must dedupe by LSN/offset.

**F4. How do you turn a CDC stream into a warehouse table?**
Land raw change events append-only (bronze). Then for the current-state table, dedupe per key by (LSN, or `ts_ms` + operation ordering) taking the last change, apply `MERGE` with delete handling (a `d` operation becomes a delete or a soft-delete flag). For history, treat the change stream directly as SCD2 input — every change is already a version, which is cleaner than diffing snapshots. Watch out for out-of-order events across partitions if you key by anything other than the primary key.

---

# G. Docker & platform

**G1. Image vs container vs volume vs network.**
An image is an immutable layered filesystem + metadata; a container is a running instance with a writable layer; a volume is managed persistent storage independent of the container lifecycle; a user-defined bridge network gives containers DNS resolution by service name. Bind mounts map host paths in — fine for code, bad for database data directories.

**G2. How do you build a good data-pipeline image?**
Multi-stage build (build deps in one stage, copy only artifacts to a slim runtime). Pin base image and dependency versions. Order layers so rarely-changing things (system packages, requirements) come before frequently-changing code — maximises cache hits. Run as a non-root user. Add a `HEALTHCHECK`. Keep secrets out of the image (build args are visible in history). Use `.dockerignore`. For Spark, match the JDK, Spark, Hadoop and connector JAR versions explicitly — version drift is the #1 cause of mystery `NoSuchMethodError`.

**G3. Compose gotchas that will cost you an evening.**
`depends_on` without `condition: service_healthy` only waits for *start*, not readiness — Debezium/Airflow will crash-loop against a not-yet-ready Postgres. Container memory limits are needed or one Spark OOM freezes everything. `localhost` inside a container is the container, not your host (`host.docker.internal` on Mac/Windows). Kafka advertised listeners must differ for in-network vs host clients — the classic "I can produce from inside but not outside" bug.

**G4. When would you move from Compose to Kubernetes?**
When you need multi-node scheduling, autoscaling, rolling deploys, self-healing, resource quotas across teams, or per-task isolation (KubernetesExecutor / Spark on K8s). For a single-machine dev environment, Compose is strictly simpler and you should say so rather than over-engineering.

---

# H. Data quality tooling

**H1. Great Expectations vs Soda vs dbt tests vs Monte Carlo/Elementary.**
GE: rich expectation library, data docs, works on Spark/pandas/SQL — powerful but heavy and verbose. Soda Core: YAML-based checks, lightweight, easy in CI, good SQL and Spark support. dbt tests: warehouse-side, trivially integrated with your models, but only after load. Elementary/Monte Carlo: **observability** — anomaly detection on volume, freshness, schema and distribution, without you writing every rule.

The mature answer: **rules where you know what "correct" means, anomaly detection where you don't.** Rules catch known failure modes; anomaly detection catches unknown ones.

**H2. Where in the pipeline do quality checks belong?**
All three: at ingest (schema/contract — fail fast or quarantine), at silver (business rules — quarantine with reason codes so the run continues), and at gold (dbt tests + reconciliation — block publication). Add a circuit breaker: if the failure rate exceeds a threshold, stop the pipeline rather than publishing garbage downstream. And make the failing rows *inspectable* (`store_failures`, quarantine tables), because a boolean pass/fail helps nobody at 2 am.
