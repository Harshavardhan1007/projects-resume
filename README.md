# Data Engineering Portfolio — Batch + Streaming Lakehouse

Two production-grade, end-to-end data engineering projects designed to clear **Data Engineer / Senior DE interviews at product companies (14–35 LPA band)** — FAANG/MAANG, Uber, Swiggy, Zomato, PhonePe, Razorpay, Flipkart, Atlassian, Salesforce, Walmart Labs.

Everything here runs on **free tiers or locally in Docker**. No credit card required beyond trials.

---

## What's inside

| File | Purpose |
|---|---|
| `README.md` | You are here. Start point, tool rationale, learning path. |
| `SETUP.md` | Machine prerequisites, account signups, Docker environment, step-by-step setup order. |
| `ARCHITECTURE.md` | Full architecture for both projects: layers, data flow, schema design, design decisions. |
| `projects/01-batch-retailpulse/README.md` | Batch project — spec, data sources, build order, logic design, testing, tuning. |
| `projects/02-streaming-fleetsense/README.md` | Streaming project — same depth. |
| `interview/` | Complete interview prep book: SQL, Python/PySpark, Spark internals, modeling, tools, system design, tuning & failure handling. |

> **No implementation code is provided on purpose.** Every doc tells you *what to build, why, in what order, and how to reason about it* — you write the code. That is what makes it defensible in an interview.

---

## The two projects

### Project 1 — `RetailPulse` (Batch)
**Real problem:** An omnichannel retailer bleeds margin from stockouts and dead inventory. Merchandising has no single view across POS, e-commerce, suppliers, and external demand signals (weather, holidays, FX).

**What you build:** A medallion lakehouse ingesting **8+ heterogeneous sources** (Postgres OLTP, REST APIs, CSV/Excel/fixed-width supplier feeds, nested JSONL clickstream, XML/Avro legacy extracts, PDF invoices, unstructured review text) into Delta Lake, modelled into a Kimball star schema in Snowflake via dbt, orchestrated by Airflow, surfaced in Streamlit.

**Headline outputs:** stockout-risk score per SKU/store, supplier SLA scorecard, customer RFM segments, review-sentiment → product quality signal, demand forecast feature store.

**Scale target:** 150M+ fact rows, ~60–100 GB in the lake (generated + real public data).

---

### Project 2 — `FleetSense` (Streaming)
**Real problem:** A last-mile delivery / ride-hailing fleet needs sub-minute detection of ETA breaches, driver fraud (GPS spoofing, impossible travel, trip collusion), and demand surge by geo-zone — before the customer complains.

**What you build:** Kafka/Redpanda ingest of GPS pings (Avro + Schema Registry), trip lifecycle events (JSON), Debezium CDC from Postgres, API-polled weather, and unstructured support-chat text. Spark Structured Streaming does watermarked dedupe, stream-static and stream-stream joins, session windows, and a `flatMapGroupsWithState` trip state machine. Exactly-once sinks to Delta + Snowflake + a low-latency serving store, with a live Streamlit ops dashboard and a DLQ + alerting path.

**Scale target:** 5–20k events/sec sustained on a laptop, with documented backpressure and state-store tuning.

---

## Why these two and not "another COVID dashboard"

Interviewers at product companies screen for four things. These projects are built to hit all four:

1. **Heterogeneity** — structured + semi-structured + unstructured, multiple protocols (JDBC, REST, SFTP, Kafka, CDC). Anyone can read one CSV.
2. **Correctness under failure** — idempotency, exactly-once, late data, schema drift, replay/backfill, DLQ. This is 60% of a senior DE interview.
3. **Modelling judgement** — SCD2, grain choice, fact types, conformed dimensions, why star and not one-big-table.
4. **Cost & performance reasoning** — skew, small files, shuffle, warehouse sizing, partition strategy, with *numbers before and after*.

---

## Tool stack — and why each one, versus the alternative

Be ready to defend every one of these in an interview. This table is the script.

| Tool | Role here | Chosen over | Why |
|---|---|---|---|
| **Apache Spark (PySpark)** | Distributed batch + streaming compute | Pandas / Polars / Flink | Pandas is single-node — dies past RAM. Polars is excellent single-node but no cluster story. Flink is superior for true event-at-a-time low latency, but Spark gives one engine + one API for both batch and streaming, which matters when the team is small. Say this exact trade-off out loud in interviews. |
| **Delta Lake** | ACID table format on object storage | Plain Parquet / Iceberg / Hudi | Plain Parquet has no atomicity, no schema enforcement, no time travel. Delta gives ACID via a transaction log, `MERGE` (needed for SCD2 + idempotency), Change Data Feed, OPTIMIZE/Z-order. Iceberg is arguably better on hidden partitioning + engine neutrality — know that Iceberg is the direction the industry is moving and be able to compare. |
| **Databricks (Free Edition)** | Managed Spark + Delta + notebooks + Jobs | Self-managed Spark, EMR, Glue | Zero cluster ops, and it's the platform most product companies actually run. Free Edition = serverless compute, Unity Catalog, and Jobs. Keep a **local Docker Spark** fallback so you're not blocked by tier limits. |
| **Snowflake** | Serving warehouse / semantic layer | BigQuery, Redshift, Postgres | Separation of storage and compute, instant scaling, zero-copy clone, time travel, `VARIANT` for semi-structured. Redshift couples storage/compute. BigQuery is equally valid — the real interview answer is "decoupled compute, per-second billing, auto-suspend". 30-day trial with $400 credits is plenty. |
| **dbt Core** | SQL transformation, tests, docs, lineage | Hand-written SQL scripts, Spark SQL only | Version-controlled, modular, DAG-aware SQL with built-in testing, incremental models, snapshots (SCD2 for free) and auto lineage docs. dbt Core is free forever; you don't need dbt Cloud. |
| **Apache Airflow** | Orchestration, scheduling, backfill, SLAs | Cron, Dagster, Prefect | Cron has no dependency graph, no retries, no backfill, no observability. Dagster/Prefect are better designed (asset-first, typed) — know why — but Airflow is what ~80% of job postings ask for. Run it via Astro CLI or Docker Compose. |
| **Kafka / Redpanda** | Durable event log, replay, decoupling | RabbitMQ, SQS, direct writes | Kafka is a *log*, not a queue: consumers replay from any offset, multiple consumer groups read independently. RabbitMQ deletes on ack. Redpanda is Kafka-API-compatible, single binary, no ZooKeeper/JVM — perfect for a laptop. |
| **Debezium** | CDC from Postgres | Query-based `updated_at` polling | Polling misses hard deletes and intra-poll updates, and hammers the source. Debezium reads the WAL — captures every change including deletes, near-zero source load. Build **both** in Project 1 and 2 so you can compare them in an interview. |
| **Confluent Schema Registry + Avro** | Contract enforcement on streams | Raw JSON everywhere | JSON on a stream = an unversioned contract that breaks silently at 3am. Avro + Registry gives compile-time-ish compatibility checks (BACKWARD/FORWARD/FULL) and 10x smaller payloads. |
| **MinIO** (local) → **Cloudflare R2 / S3** | Object storage / data lake | Local filesystem | S3-compatible API means your code is identical locally and in cloud. R2 has zero egress fees and a genuinely usable free tier. |
| **Docker + Docker Compose** | Reproducible local environment | "Works on my machine" | One `docker compose up` gives Postgres, Redpanda, MinIO, Airflow, Spark, Grafana. This alone signals seniority. |
| **Great Expectations or Soda Core** | Data quality contracts on the lake | Only dbt tests | dbt tests cover warehouse SQL. You also need validation *before* data lands — at bronze/silver — with quarantine, not just failure. |
| **Streamlit** | Analytics + ops dashboards | Power BI / Tableau / Superset | Free, pure Python, deploys to Streamlit Community Cloud in minutes, and shows you can close the loop to a consumer. |
| **Prometheus + Grafana** | Pipeline & stream observability | Logs only | Consumer lag, batch duration, records/sec, state store size. "How do you know it's healthy?" is a guaranteed question. |
| **OpenMetadata or DataHub** *(optional, stretch)* | Catalog + lineage + governance | — | Only add if you have time. Big differentiator at senior level. |

---

## Prerequisites — what you must know before starting

Be honest with yourself. If you're weak in a row, fix it before writing pipeline code.

| Area | Minimum bar | Fast fix |
|---|---|---|
| **SQL** | Window functions, CTEs, self-joins, set ops, `QUALIFY`, query plans | *SQL for Data Analysis* (Cathy Tanimura); StrataScratch / DataLemur hard problems |
| **Python** | Typing, dataclasses, generators, context managers, `pytest`, packaging, virtualenv/uv | *Fluent Python* ch.1–5, 14, 17; Real Python |
| **Linux/CLI** | ssh, pipes, `jq`, env vars, file permissions, `cron` | MIT *Missing Semester* |
| **Git** | Branching, rebase, PR flow, `.gitignore` | Pro Git ch.1–3 |
| **Data modelling** | Star schema, grain, SCD | Kimball *The Data Warehouse Toolkit* ch.1–3 (non-negotiable) |
| **Distributed systems basics** | Partitioning, replication, CAP, at-least-once vs exactly-once | Kleppmann *DDIA* ch.1, 5, 6, 7, 11 (the single highest-ROI book for DE interviews) |
| **Docker** | Images vs containers, volumes, networks, compose | Docker official *Get Started* |
| **Spark** | RDD vs DataFrame, lazy eval, shuffle, partitions | *Learning Spark 2nd ed* (free PDF from Databricks) + *Spark: The Definitive Guide* |

---

## Learning path (12 weeks, ~12–15 hrs/week)

| Week | Focus | Deliverable |
|---|---|---|
| 1 | Prereq gap-fill: SQL windows, Python idioms, Docker Compose | Local Postgres + MinIO + Airflow running |
| 2 | Data generation + source simulation; lake layout; file formats | Landing zone populated from 8 sources, all formats |
| 3 | Spark fundamentals; bronze layer; schema-on-read; corrupt record handling | Bronze Delta tables + quarantine |
| 4 | Silver: cleansing, dedupe, conformed dims, SCD2 with MERGE | Silver layer + data quality gate |
| 5 | Gold: star schema design, fact grains, aggregates | Gold Delta marts |
| 6 | Snowflake load + dbt: staging → intermediate → marts, tests, snapshots, docs | dbt project passing `dbt build` |
| 7 | Airflow: DAG design, dynamic task mapping, sensors, backfill, SLAs | Full orchestrated batch run + backfill demo |
| 8 | Batch tuning + failure drills; Streamlit dashboard; write the case study | **Project 1 done + documented** |
| 9 | Kafka/Redpanda + Avro + Schema Registry + producers; Debezium CDC | Streams flowing, schemas registered |
| 10 | Structured Streaming: watermarks, dedupe, stream-static & stream-stream joins | Bronze + silver streams with checkpoints |
| 11 | Stateful processing: windows, `flatMapGroupsWithState`, fraud rules, DLQ, exactly-once sinks | Gold streams + alerts |
| 12 | Streaming tuning, chaos drills, Grafana, live Streamlit, case study | **Project 2 done + documented** |

Then: 3–4 weeks purely on `interview/`, revisiting the projects as your answer material.

---

## Where to learn each thing (free / cheap, ranked)

- **Spark** — *Learning Spark 2e* (free, Databricks); Databricks Academy free self-paced *Data Engineering with Databricks*; Spark UI itself is the best teacher — read one job's stages every week.
- **Delta/Lakehouse** — delta.io docs; Databricks Lakehouse whitepaper (CIDR 2021).
- **Kafka** — Confluent Developer (free courses, genuinely excellent); *Kafka: The Definitive Guide* 2e (free from Confluent).
- **dbt** — dbt Learn (free); *Analytics Engineering with dbt* fundamentals course.
- **Airflow** — Astronomer Academy (free); Airflow official *Best Practices* page — read it twice.
- **Snowflake** — Snowflake Quickstarts; *Snowflake Cookbook*; the Query Profile UI.
- **Modelling** — Kimball *DW Toolkit* 3e; Data Vault only if you want the enterprise-scale contrast.
- **Systems thinking** — *Designing Data-Intensive Applications* (Kleppmann). Read ch.11 twice before Project 2.
- **Streaming semantics** — *Streaming Systems* (Akidau) ch.1–4; the "Dataflow Model" paper for watermarks.

---

## How to make this resume-worthy

Do **not** write "Built an ETL pipeline using Spark and Airflow."

Write outcome + scale + technique:

> Built a Delta Lakehouse ingesting 8 heterogeneous sources (JDBC/CDC, REST, SFTP, Kafka) across CSV/JSON/XML/Avro/Parquet/PDF into a Kimball star schema; processed 150M+ fact rows daily. Cut end-to-end runtime 42 min → 9 min via partition pruning, broadcast joins, skew salting and Z-ordering; reduced Snowflake spend 38% through warehouse right-sizing and incremental dbt models. Implemented idempotent MERGE-based loads, SCD2 history, quarantine + DLQ handling, and 60+ automated data quality checks with freshness/volume anomaly alerting.

Rules:
- Every bullet has a **number**. Measure before and after — screenshot the Spark UI and Snowflake Query Profile.
- Keep a `docs/decisions/` folder of ADRs (Architecture Decision Records). Interviewers love "here's why I rejected X".
- Record a 3-minute Loom walkthrough and link it. Almost no candidate does this.
- Put the architecture diagram in the repo README as an image. First thing anyone looks at.

---

## Repo layout to build toward

```
projects-resume/
├── README.md  SETUP.md  ARCHITECTURE.md
├── docs/decisions/            # ADRs: why Delta over Iceberg, etc.
├── projects/
│   ├── 01-batch-retailpulse/
│   │   ├── README.md
│   │   ├── infra/             # docker-compose, terraform-ish, minio init
│   │   ├── ingestion/         # source connectors, config-driven
│   │   ├── spark/             # bronze / silver / gold jobs
│   │   ├── dbt/               # models, snapshots, tests, macros
│   │   ├── airflow/dags/
│   │   ├── quality/           # GE / Soda suites
│   │   ├── dashboards/        # streamlit
│   │   └── tests/             # pytest: unit + integration + chaos
│   └── 02-streaming-fleetsense/
│       ├── README.md
│       ├── infra/  producers/  streaming/  serving/  dashboards/  tests/
└── interview/
```

---

## Pushing this to your GitHub repo

These files were generated for you locally. To publish them to
`https://github.com/Harshavardhan1007/projects-resume.git`:

```bash
# from the folder containing this README
git init
git add .
git commit -m "docs: portfolio architecture, build guides and interview prep"
git branch -M main
git remote add origin https://github.com/Harshavardhan1007/projects-resume.git
git push -u origin main
# if the repo already has commits:  git pull --rebase origin main  then push
```

---

## Ground rules while building

1. **Config over code.** Sources defined in YAML, one generic ingestion engine. This is the difference between a junior and a senior repo.
2. **Idempotent everything.** Re-running any task for any date must produce the identical result.
3. **Fail loudly, quarantine quietly.** Bad rows go to a quarantine table with a reason code; they never silently vanish and never break the run.
4. **Measure, then optimise.** No tuning claim without a before/after number.
5. **Write the ADR when you make the decision**, not the night before the interview.
