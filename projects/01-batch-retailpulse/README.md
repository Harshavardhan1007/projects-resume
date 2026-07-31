# Project 1 — RetailPulse: Omnichannel Retail Lakehouse (Batch)

> **Read `../../ARCHITECTURE.md` Part A + Part B first.** This file is the build guide: order of work, logic design, and acceptance criteria. No code — you write it.

---

## 1. The problem statement (put this at the top of your repo)

A 500-store omnichannel retailer loses an estimated 4–7% of revenue to stockouts and carries 20%+ dead inventory. Data lives in an OLTP Postgres, supplier SFTP drops, a clickstream export, a legacy ERP, review text, and PDF invoices — none of it joined. Merchandising, supply chain, and CX each report different numbers.

**Objective:** a governed lakehouse that produces daily, trustworthy answers to five questions (stockout risk, supplier SLA, customer value/churn, product quality signal from reviews, demand drivers), with SLAs, data quality gates, and full lineage.

**Success criteria (state these as measurable):** pipeline completes by 06:00 IST daily; freshness SLA ≤ 4 h; 100% of DQ critical tests pass; any single day can be reprocessed idempotently in < 15 min; dashboard p95 query < 3 s.

---

## 2. Build order (do not jump ahead)

### Stage 0 — Contracts before code
1. Write `config/sources.yml`: one entry per source with `source_id, system, entity, format, protocol, schema_path, primary_key, watermark_column, load_type (full|incremental|cdc), sla_minutes, pii_columns, owner`.
2. Write JSON-Schema / Avro schema files per source under `contracts/`.
3. Define reason codes for quarantine (`SCHEMA_MISMATCH`, `NULL_PK`, `FK_ORPHAN`, `OUT_OF_RANGE`, `DUPLICATE`, `PARSE_ERROR`).

*Why first:* your entire ingestion layer becomes one generic engine driven by config. This is the design decision that makes the repo look senior.

### Stage 1 — Sources & data generation
- Load Olist CSVs into Postgres with proper PKs/FKs/indexes and an `updated_at` trigger. This is your OLTP.
- Write a **seeded** generator (Faker + numpy RNG, fixed seed) that amplifies to target volume while preserving realistic distributions: Pareto on product velocity, weekly/seasonal demand cycles, promo lift, geographic clustering. Deliberately inject *dirty data*: ~1% nulls in non-critical fields, 0.3% duplicates, 0.1% malformed rows, 0.05% out-of-range values, mixed date formats, mixed casing, trailing whitespace, currency in two units. **Your pipeline must survive its own generator.**
- Generate supplier feeds to the SFTP container: one CSV, one fixed-width, one XLSX per day.
- Generate PDF invoices and clickstream JSONL.gz; download the Amazon Reviews subset.
- Write API pollers for weather/holiday/FX.

**Logic design for the generator:** demand(sku, store, day) = base_rate × seasonality(day) × promo_lift × weather_effect × store_factor, sampled from a negative binomial (over-dispersed counts, more realistic than Poisson). Inventory = previous on-hand − sales + receipts, with lead-time noise per supplier so the SLA scorecard has real variance.

### Stage 2 — Landing + ingestion engine
Build **one** generic ingestion module with pluggable readers per protocol (`jdbc`, `rest`, `sftp`, `object`, `cdc`) and per format. Responsibilities:
- Resolve the watermark (last successful high-water mark stored in an ops table), read only new data.
- For JDBC: partitioned reads (`partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`) so you don't single-thread 100M rows. Reason about source load — use a read replica in real life.
- Write to `landing/...` untouched, plus a manifest (file list, byte counts, sha256, record count, source watermark, run_id).
- Emit a run record to `ops.ingest_runs` (status, rows, bytes, duration, error).

**Idempotency logic:** the write path is `landing/{source}/{entity}/ingest_dt=X/run_id=Y/`. Re-running the same logical date creates a new `run_id`; downstream bronze selects the *latest successful* run for that date. Never overwrite in place.

### Stage 3 — Bronze
- One Spark job, config-driven, per source entity.
- Parse with an **explicit schema** (never infer in production — infer once during development, then freeze the schema file). Enable `mode=PERMISSIVE` with a `_corrupt_record` column, or `badRecordsPath`.
- Add lineage columns. Compute `_row_hash` over business columns.
- Write append-only Delta partitioned by `ingest_dt`.
- Log the observed schema vs contract schema; emit a `SCHEMA_CHANGE` event on drift.

**Format-specific logic notes:**
- *Fixed-width:* read as a single string column, then slice by a positions map from config. Handle EBCDIC-style padding and signed overpunch if you want extra credit.
- *XLSX:* read on the driver with `openpyxl` into a small DataFrame, then `createDataFrame`. Never try to distribute Excel parsing.
- *XML:* `spark-xml` with `rowTag`; explode repeated elements; handle attributes vs elements.
- *Nested JSONL:* keep it nested in bronze; explode in silver. Bronze should mirror the source.
- *PDF:* `binaryFile` source to get bytes distributed, then a pandas UDF wrapping `pdfplumber` to extract text + tables. Store raw text in bronze; parse fields in silver. Handle multi-page and scanned (OCR fallback) as documented limitations.
- *Images:* `binaryFile` → extract EXIF/dimensions/hash only. Don't store pixels in Delta.

### Stage 4 — Silver
For each entity:
1. Select the latest successful bronze batch(es) for the window.
2. Cast + normalise (trim, upper/lower, unify date parsing across the mixed formats you injected, convert currency via the FX table effective on the transaction date — a genuinely non-trivial join).
3. **Dedupe:** window by natural key, order by event time desc then ingest time desc, keep rank 1. Record how many were dropped.
4. **Validate:** run the DQ suite. Rows failing `error`-severity rules go to `quarantine_{entity}` with `reason_code` + raw payload. `fatal` rules (e.g. PK null rate > 1%) abort the task.
5. **SCD2 for dimensions** — logic design:
   - Compute a `record_hash` over tracked attributes.
   - `MERGE INTO silver.customer tgt USING staged src ON tgt.customer_id = src.customer_id AND tgt.is_current`
   - When matched AND hash differs → set `valid_to = src.effective_ts - 1ms`, `is_current = false`.
   - Then insert the new version with `valid_from = effective_ts`, `valid_to = '9999-12-31'`, `is_current = true`.
   - Delta can't do "update then insert" for the same key in one MERGE — you need the standard **two-step** pattern (union a "dummy" row set, or run update-then-insert). Understanding *why* is a common interview question.
6. Sessionise clickstream: order events per user, start a new session when gap > 30 min (`lag()` + cumulative sum of the gap flag). Classic window-function problem.
7. Review NLP: sentiment score per review + aspect extraction (keyword or a small model via pandas UDF). Batch it — don't call a model per row.

### Stage 5 — Gold
- Generate `dim_date` (a Python loop → one small table; include fiscal calendar and holiday flags joined from Nager.Date).
- Build dimensions from silver SCD2 tables, assigning surrogate keys. Always add the `-1 Unknown` member.
- Build facts by joining silver transactions to dimension **versions valid at the transaction timestamp** (`fact.event_ts BETWEEN dim.valid_from AND dim.valid_to`) — this is the point of SCD2 and a guaranteed interview probe.
- `fct_shipment` accumulating snapshot: one row per shipment, updated via MERGE as each milestone lands; store both timestamps and derived lag columns.
- `fct_inventory_daily` periodic snapshot: full grid of SKU×store×day, including zero rows (that's what makes stockout measurable — a missing row is not a zero).
- `feat_demand_daily`: lag features (t-1, t-7, t-28), rolling mean/std, promo flags, weather, holiday, price index. Compute with window functions; be careful about **leakage** (only past information).
- `agg_daily_store_product` for dashboard speed.

**Stockout risk logic design (not code):** days_of_cover = on_hand / rolling_7d_avg_daily_demand; expected_demand_over_lead_time = avg_daily_demand × supplier_lead_time; safety_stock = z × σ_demand × √lead_time; risk_score = P(demand over lead time > on_hand) under a normal/negbinom assumption. Bucket into High/Med/Low. Document assumptions in the README — showing you know it's an approximation is a plus.

### Stage 6 — Snowflake + dbt
- Create the external stage over your gold prefix, plus file formats. Load with `COPY INTO` (Airflow task) — use `PURGE=FALSE`, and track loaded files via `COPY` load history for idempotency.
- dbt: staging views → intermediate → marts. Add `sources.yml` with freshness. Add tests (target: 60+). Add `snapshots` for at least one dimension so you can compare *Spark MERGE SCD2* vs *dbt snapshot SCD2* — excellent interview material.
- `dbt docs generate` → serve the lineage graph; screenshot it for your README.
- Add a singular test that reconciles `SUM(net_amt)` in `fct_order_line` against the source OLTP total for the same window. Reconciliation tests are what senior reviewers look for.

### Stage 7 — Airflow
DAG set:
- `dag_00_source_registry_ingest` — dynamically mapped over `sources.yml`; TaskGroup per source; sensors for SFTP/object arrival (deferrable); writes landing + manifest.
- `dag_10_lakehouse_transform` — bronze → DQ gate → silver → DQ gate → gold. Triggered by a **Dataset** produced by DAG 00.
- `dag_20_warehouse_load` — COPY INTO + `dbt build --select state:modified+` (use dbt's state comparison against a stored manifest).
- `dag_90_backfill` — parameterised start/end date, `max_active_runs=1`, chunked, reusing the same task callables.
- `dag_99_observability` — freshness checks, anomaly detection on row counts, cost report, Slack digest.

Design rules: no business logic in the DAG file (DAGs call functions/jobs); templated `{{ data_interval_start }}` everywhere; `on_failure_callback`; SLAs; pools to cap Snowflake concurrency; catchup configured deliberately (and explain your choice).

### Stage 8 — Dashboard, chaos, docs
- Streamlit pages per `ARCHITECTURE.md` B.7 including the **Pipeline Health** page.
- Run every drill in `ARCHITECTURE.md` D.1 and record results.
- Write the tuning table with real before/after numbers.
- Write 6–10 ADRs.

---

## 3. Testing strategy

| Level | What | Tool |
|---|---|---|
| Unit | Pure transformation functions on small DataFrames; parsers (fixed-width, PDF, XML); SCD2 logic; sessionisation edge cases | `pytest` + `chispa` (DataFrame equality) |
| Integration | End-to-end on a tiny fixture dataset through the real stack in Docker | `pytest` + compose |
| Data quality | Expectations on real data at bronze/silver/gold | Great Expectations / Soda Core |
| Warehouse | Schema + business rules + reconciliation | dbt tests |
| Chaos | Failure injection matrix | custom `tests/chaos/` |
| Regression | Golden-file comparison of gold outputs for a frozen input day | `pytest` |
| Performance | Fixed benchmark job with recorded runtime; fail CI if runtime regresses > 20% | custom |

**Edge cases to explicitly test:** empty source file; file with header only; duplicate PKs in one batch; PK null; a record whose dimension doesn't exist yet; a record dated 2 years ago arriving today; two updates to the same key within one batch (which wins?); a batch replayed twice; a partially written file; timezone boundary at 00:00 IST; leap day; currency with no FX rate that day.

---

## 4. Interview talking points this project earns you

1. Config-driven ingestion across 5 protocols and 10 formats — "adding a source is a YAML PR".
2. Idempotency: manifest + `_row_hash` + `_batch_id` + MERGE, proven by replaying a day.
3. SCD2 implemented two ways (Delta MERGE and dbt snapshot) with a comparison.
4. Three fact types + factless + bridge + junk dimension — you can discuss grain fluently.
5. Late-arriving dimensions handled with an Unknown member and a repair job.
6. Quarantine-with-reason-codes instead of failing the run.
7. Reconciliation and anomaly detection catching silent failures.
8. Measured tuning: skew salting, broadcast, Z-order, incremental dbt — with numbers.
9. Cost engineering in Snowflake with per-model attribution.
10. Backfill design that doesn't double-count.

---

## 5. Stretch goals (only after the core is done)

- Swap Delta for **Iceberg** on one table and write an ADR comparing them.
- Add **Unity Catalog / OpenMetadata** for lineage + PII tagging + column-level masking on customer email.
- Add a simple **forecast model** on `feat_demand_daily` (LightGBM) and serve predictions back into the mart — gives you an "ML feature store" story.
- Add **data contracts CI**: a PR that changes a source schema fails the build unless the contract version is bumped.
- Add **cost dashboard** on `WAREHOUSE_METERING_HISTORY` with dbt model attribution via query tags.
