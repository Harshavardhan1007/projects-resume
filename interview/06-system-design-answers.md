# Data System Design — Questions **With Worked Answers**

15 designs. Each follows the same 7-step framework. Practise on a whiteboard, timed at 45 minutes.

---

## The framework (use it every single time)

1. **Clarify** — who consumes it, what decision does it drive, required latency, required accuracy, retention, compliance. *Never start drawing before this.*
2. **Quantify** — events/sec, bytes/event, daily volume, peak:average ratio, growth, query QPS, concurrency. Write the numbers on the board.
3. **Draw the flow** — sources → ingest → storage → process → serve → consume.
4. **Choose and justify** — every component with an alternative you rejected and why.
5. **Model the data** — grain, schema, partitioning, file format.
6. **Handle failure** — retries, idempotency, backfill, DLQ, late data, schema drift, monitoring, SLAs.
7. **Cost & scale** — what breaks at 10× and what you'd change; where the money goes.

**Back-of-envelope constants worth memorising:** 1 event/sec ≈ 86.4k/day ≈ 2.6M/month. 1 KB × 10k eps ≈ 10 MB/s ≈ 864 GB/day. Parquet+Snappy typically compresses JSON 5–10×. A Spark executor core processes roughly 10–50 MB/s of Parquet for moderate transformations. Object storage costs ~$23/TB/month; a Snowflake XS warehouse is ~1 credit/hour.

---

## Q1. Design a data platform for an e-commerce company (the canonical opener)

**Clarify:** 10M users, 500k orders/day, ~50 microservices, analysts + ML + finance as consumers. Latency: daily for finance, minutes for ops, seconds for fraud. Retention 5 years, GDPR applies.

**Quantify:** 500k orders/day × ~4 lines = 2M fact rows/day = 730M/year. Clickstream 200M events/day × 1 KB = 200 GB/day raw, ~30 GB compressed. Total lake growth ~12 TB/year.

**Design:**
- **Ingest** — CDC (Debezium) off transactional Postgres/MySQL for order/customer/product state; Kafka for behavioural events emitted directly by services; batch pulls for third-party SaaS (payments, ads, CRM) via a config-driven connector framework or Airbyte/Fivetran.
- **Storage** — object storage lake with Delta/Iceberg, medallion layers, partitioned by event date, clustered by entity.
- **Process** — Spark for batch and streaming; dbt for warehouse modelling.
- **Serve** — Snowflake/Databricks SQL for BI, a metrics layer for definitions, Redis/Postgres for operational lookups, a feature store for ML.
- **Orchestrate** — Airflow with Datasets; **Govern** — catalog with lineage, PII tags, column masking; **Observe** — freshness/volume/quality + cost dashboards.

**Model:** conformed `dim_customer`, `dim_product`, `dim_date`; facts for orders, sessions, inventory, returns, ad spend. Bus matrix on the board.

**Failure:** every load idempotent (MERGE/`replaceWhere`), quarantine + DLQ, contracts on CDC topics, reconciliation against source totals, freshness SLAs per domain, backfill DAG.

**10×:** the clickstream path dominates — move it to Iceberg with hidden partitioning, add tiered storage, precompute session aggregates, and push the raw grain to cheaper storage with a 90-day hot window.

---

## Q2. Design a real-time fraud detection pipeline

**Clarify:** block or flag? (Blocking means the pipeline is in the request path with a hard latency SLO; flagging is async.) Assume: score within 200 ms in-path, plus async batch investigation.

**Quantify:** 5k transactions/sec peak, ~2 KB each = 10 MB/s. Rules + a model. False-positive cost is high (blocked legitimate customers).

**Design:** transaction service publishes to Kafka (`txn.events`, keyed by `account_id`, 24 partitions). Two paths:
- **In-path (synchronous)**: the service calls a scoring API that reads precomputed features from a low-latency store (Redis) — features like "transactions in last 5 min", "distinct merchants in last hour", "distance from last transaction". The API must never depend on the streaming job being alive; degrade to rules-only if features are stale.
- **Streaming (feature computation)**: Flink or Spark Structured Streaming consumes `txn.events`, computes windowed aggregates per account/card/device/IP with watermarks, writes to Redis with a TTL, and also appends everything to the lake.
- **Batch**: nightly Spark job recomputes the same features from the lake for training, and a consistency job compares batch vs streaming feature values (training/serving skew — mention this, it's a strong signal).
- **Feedback loop**: confirmed fraud labels flow back to the lake and retrain the model; the label arrives days later (chargebacks), so your training set has a **label delay** — design for it.

**Failure:** DLQ for unparseable events, at-least-once with idempotent feature upserts, state TTL per key, alert dedupe by `alert_id`, graceful degradation to rules if the feature store is stale (and a `feature_age` field so the model knows).

**Trade-off to state:** exactly-once matters less here than latency and availability — a duplicate score is harmless, a 2-second delay is not.

---

## Q3. Design a CDC pipeline from 50 microservice databases into a lake

**Clarify:** consistency requirements, whether deletes matter, per-service ownership, schema change frequency.

**Design:** Debezium connectors on Kafka Connect (distributed mode, one connector per DB, tables selected by config), one topic per table, Avro + Schema Registry with BACKWARD compatibility. Land raw change events append-only in bronze via a **single generic** Spark streaming job driven by a topic registry (not 50 hand-written jobs). Silver applies per-key last-write-wins by LSN with delete handling. Gold models per domain.

**Key decisions to defend:**
- Topic-per-table, not topic-per-database — independent scaling and retention.
- Keep raw change events forever in bronze; they're your SCD2 source and your replay path.
- Ordering is per-partition, so key by primary key.
- Schema changes handled by contract CI + additive-only policy; breaking changes go to a versioned topic.

**Failure:** replication-slot lag monitoring (the disk-fill risk), connector restart producing duplicate events (dedupe by LSN), initial snapshot throttling, out-of-order across a table with composite keys, and a per-table reconciliation job comparing source `COUNT(*)`/checksums to bronze on a schedule.

**Scale note:** the operational problem at 50 databases is not throughput, it's **configuration and ownership** — so build a self-service registry where a service team declares its tables, and CI provisions the connector.

---

## Q4. Design a metrics/analytics platform serving 500 analysts

**Clarify:** query concurrency, freshness expectation, self-serve vs curated, cost ownership.

**Design:** curated marts (star schema) + a **semantic/metric layer** where each metric is defined once (`revenue = SUM(net_amt) FROM fct_order_line`) with its dimensions and time grain, consumed by BI, notebooks, and APIs. Pre-aggregate the top query patterns. Multi-cluster warehouse for concurrency, separate warehouses per team for cost attribution. Query tagging → chargeback dashboard.

**Governance:** certified vs sandbox datasets (a visible "gold badge"), a catalog with ownership and freshness, a deprecation process, and a "no direct raw access" policy with an escape hatch.

**The real answer they want:** the hard problem isn't compute, it's **metric consistency and trust**. Two dashboards showing different revenue destroys the platform's credibility. Semantic layer + conformed dimensions + certification is the fix.

---

## Q5. Design the ingestion of 100 heterogeneous file-based sources

**Design:** a **metadata-driven framework**. A source registry (YAML/table) with: connection, protocol, format, schema reference, load type, key, watermark, SLA, owner, PII flags. One generic Airflow DAG using dynamic task mapping over the registry; one generic Spark job parameterised by source id. Adding source #101 is a pull request against config, reviewed by CI that validates the schema file.

**Components:** arrival detection (deferrable sensor / event notification), completeness check (manifest file or size-stable check — never process a file that's still being written), landing with manifest + checksum, dedupe by file hash, parse to bronze with contract validation, quarantine, per-source metrics and SLA alerts.

**Failure:** duplicate delivery, partial file, out-of-order files, a source that silently stops sending (this is why you need a *freshness* alert, not just a failure alert), encoding changes, and header drift.

**Say this:** "The engineering value is in *not* writing 100 pipelines. I'd expect 3–5 reader implementations and 100 config entries."

---

## Q6. Design a system to process 10 TB/day of clickstream

**Quantify:** 10 TB/day raw ≈ 115 MB/s sustained, peaks maybe 3–5×. ~1 KB events → ~10B events/day → ~115k eps average.

**Design:** edge collector → Kafka (heavily partitioned, short retention, compressed) → streaming job writing raw Avro/Parquet to the lake partitioned by `event_date/hour` → hourly compaction into large Parquet/Delta files → sessionisation job → aggregate marts for the warehouse. Keep only aggregates and a sampled raw slice in the warehouse; the full grain stays in the lake.

**Key points:** compression and columnar format (10 TB JSON → ~1–1.5 TB Parquet); partition by hour not minute; compaction is mandatory; sessionisation is stateful and expensive — do it incrementally with a watermark; retention tiering (hot 30 days, warm 1 year, archive beyond).

**Cost:** at this volume, the storage format and retention policy decide the bill more than the compute engine. Make that point explicitly.

---

## Q7. Design a data quality / observability framework

**Layers:** (1) contracts at the boundary; (2) rule-based validation at each layer with severity levels and quarantine; (3) anomaly detection on metadata (volume, freshness, null rate, distribution, schema); (4) reconciliation against sources; (5) lineage-aware impact analysis so an alert says "these 12 downstream dashboards are affected"; (6) an incident workflow with owners and SLAs.

**Storage:** a `dq_results` table (run_id, dataset, rule, severity, rows_checked, rows_failed, timestamp) so you can trend quality over time and report a "data health score" per domain.

**The differentiator answer:** most failures are **silent**, not loud. A job that succeeds while loading 10% of the rows is far more damaging than a job that crashes. So the framework must monitor *the data*, not just *the job*.

---

## Q8. Design a backfill of 5 years of history without breaking production

**Design:** a separate compute cluster/warehouse; chunk by month (or by partition), bounded concurrency, idempotent partition-scoped writes (`replaceWhere` / `INSERT OVERWRITE PARTITION`), a resumable checkpoint table recording completed chunks, a dry-run mode reporting affected row counts, and validation after each chunk.

**Two strategies:** (a) **in-place** — overwrite partitions in the live table; fast, but consumers see a moving target; (b) **shadow/blue-green** — build a full new version of the table, validate it against the old one, then atomically swap (a view pointer, or Delta `RESTORE`/rename). Prefer (b) for anything consumers depend on; it also gives instant rollback.

**Ordering:** backfill oldest-first if downstream aggregates are cumulative, newest-first if the business cares most about recent data — say that you'd ask.

**Watch for:** double-counting in downstream incremental models (they must be full-refreshed or use a lookback that covers the backfill), SCD2 history that must be rebuilt in effective-date order, and cost — a 5-year backfill on an XL warehouse is a memorable bill.

---

## Q9. Design a near-real-time dashboard (sub-minute) on top of a batch lakehouse

**Design:** hybrid. Batch pipeline owns history and correctness (the source of truth). A streaming path computes the *current* incomplete period (today so far) into a serving store. The dashboard unions "history from the warehouse" with "today from the serving store", with a clearly marked boundary timestamp.

**Reconciliation:** at end of day the batch layer recomputes today and overwrites the streaming estimate — and you monitor the delta between them as a quality metric. This is Lambda, and it's still the right answer for this requirement; say so, and say why (batch reprocessing is cheap and trusted; streaming gives freshness).

**Alternative to mention:** an incremental warehouse table refreshed every 5 minutes with a merge, avoiding a second engine entirely. Often good enough and much cheaper — always offer the simpler option.

---

## Q10. Design a multi-tenant data platform (SaaS, 1000 customer tenants)

**Isolation options:** (a) database/schema per tenant — strongest isolation, worst at 1000 tenants (metadata explosion, 1000 pipelines); (b) shared tables with a `tenant_id` column + row-level security — scalable, but a bug leaks data across tenants, so RLS must be enforced centrally, not in every query; (c) hybrid — shared for small tenants, dedicated for large/regulated ones.

**Recommend (c)** with `tenant_id` as the leading clustering/partition column, RLS policies bound to a session/role attribute, per-tenant cost attribution via query tags, per-tenant SLAs, and noisy-neighbour protection (separate warehouses or resource quotas for heavy tenants).

**Must mention:** deletion on tenant offboarding, per-tenant encryption keys if regulated, and data residency (EU tenants' data must not leave the EU — which may force separate regional deployments).

---

## Q11. Design an ML feature platform (batch + online)

**Design:** feature definitions in code, computed once, served two ways — **offline store** (lake tables, point-in-time correct for training) and **online store** (Redis/DynamoDB, low latency for inference). The offline store must support **point-in-time joins**: for a label at time T, features must reflect only what was known at T, or you leak the future and your model looks brilliant offline and fails in production. This is the single most important thing to say.

**Consistency:** either compute features once in streaming and materialise to both stores, or compute in both and run a continuous skew check. Version every feature; never mutate a feature definition in place.

**Governance:** feature ownership, lineage back to source tables, freshness SLAs (a stale feature silently degrades a model), and a monitoring path for feature drift.

---

## Q12. Design a GDPR-compliant "right to erasure" on an immutable lake

**The tension:** the lake is append-only and immutable; GDPR demands deletion within 30 days.

**Design:** (1) **Crypto-shredding** — encrypt each subject's PII with a per-subject key held in a key vault; erasure = destroy the key, rendering the data unreadable without rewriting petabytes. This is the elegant answer. (2) **Physical deletion** via Delta/Iceberg `DELETE` + `OPTIMIZE`/rewrite + `VACUUM`, driven by a subject → table/partition index so you don't scan everything. (3) **Tokenisation** — keep only tokens in analytics and delete the mapping.

Also: propagate deletion to downstream copies (warehouse, backups, feature store, caches, exports), handle time travel and backups (you must shorten retention or exclude PII tables), maintain an auditable erasure log, and distinguish erasure from legal retention obligations (financial records often must be kept — anonymise instead).

---

## Q13. Design the migration of a 500-table on-prem Hadoop warehouse to the cloud

**Approach:** (1) inventory and profile — which tables are actually queried (most aren't), sizes, dependencies, owners; (2) classify — retire, lift-and-shift, or re-architect; (3) prioritise by business value, not by table order; (4) build the target platform and pipelines for one domain end-to-end as a pilot; (5) run **dual-write / parallel-run** with automated reconciliation for 2–4 weeks; (6) cut consumers over per domain with a rollback plan; (7) decommission.

**Key points:** never big-bang. Migrate consumers, not tables. Reconciliation must be automated (row counts, sums, row-level hashes) or nobody will trust the new system. Expect the hardest part to be undocumented business logic buried in old scripts — budget for archaeology. Use the migration to fix modelling, but timebox it: "migrate then improve" beats a rewrite that never lands.

---

## Q14. Design a pipeline where the source API is unreliable and rate-limited

**Design:** an extraction service with a token-bucket rate limiter, exponential backoff with jitter, respect for `Retry-After`, a circuit breaker after N consecutive failures, cursor-based pagination with a persisted cursor so a run resumes mid-stream, and per-page checkpointing so a failure at page 900 of 1000 doesn't restart from page 1. Land raw responses immediately (before parsing) so a parse bug never costs you an API quota.

**Idempotency:** dedupe by the API's record id + a content hash. **Completeness:** if the API offers a total count, assert it; otherwise detect gaps in the cursor sequence. **Backfill:** a separate slow-lane job with a lower rate limit so it never starves the incremental job. **Monitoring:** alert on records-per-run anomalies, not just errors — an API that silently returns an empty page is the failure you'll actually hit.

---

## Q15. Design a cost-attribution and FinOps system for the data platform

**Design:** tag everything at the point of execution — query tags per dbt model and per Airflow DAG/task, cluster tags per job, storage prefixes per domain. Collect from `ACCOUNT_USAGE`/cloud billing APIs into a warehouse table modelled as a fact (`fct_platform_cost` at grain: day × workload × team × resource). Join to a lineage/usage fact so you can compute **cost per dataset** and **cost per consumer**.

**Then act:** a weekly report of the top 20 costliest models with a trend; alerts on week-over-week jumps; identification of datasets that cost money and have zero downstream reads in 90 days (delete them); resource monitors with hard caps in non-prod.

**Say this:** cost is a data product like any other — model it, test it, and give it an owner. Most companies discover their platform bill by receiving the invoice.

---

## Cross-cutting things to say in *any* design

- "What's the decision latency?" before choosing batch vs streaming.
- "How do I know it's right?" — reconciliation and quality checks named explicitly.
- "How do I replay this?" — every design needs an answer.
- "What's the blast radius when it breaks, and who gets paged?"
- "What does this cost per month, and what's the dominant term?"
- "What breaks first at 10×?" — name the specific component.
- Always offer the **simpler alternative** you considered and say why you rejected it. Reaching straight for Kafka + Flink when a 15-minute incremental batch would do is a downgrade signal, not an upgrade signal.
