# SETUP — Environment, Accounts, and Order of Operations

Everything below is free tier or free forever. Total cost: ₹0.

---

## 1. Machine prerequisites

| Requirement | Minimum | Recommended | Notes |
|---|---|---|---|
| RAM | 16 GB | 32 GB | 16 GB works if you don't run both projects' stacks at once |
| CPU | 4 cores | 8 cores | Spark local mode parallelism = cores |
| Disk | 100 GB free | 250 GB SSD | Lake data + Docker images + Delta history |
| OS | Linux / macOS / Windows + WSL2 | Ubuntu 22.04 or macOS | **On Windows, use WSL2 — do not run this natively** |

If you're on 8 GB RAM: scale the synthetic data down 10x, use Databricks Free Edition for all Spark work, and run only Postgres + Redpanda locally.

---

## 2. Local software to install

| Software | Version | Install | Why |
|---|---|---|---|
| Docker Desktop / Engine + Compose v2 | latest | docker.com | Entire local stack |
| Python | 3.11 (not 3.12+ — Spark/Airflow lag) | `pyenv` or `uv` | Pipeline code |
| `uv` | latest | `pip install uv` | 10–100x faster than pip; also manages venvs |
| Java | JDK 17 | `sdkman` | Spark runtime requirement |
| Git | latest | — | |
| `jq`, `yq`, `curl`, `make` | — | apt/brew | Debugging JSON/YAML APIs |
| DBeaver *or* DataGrip | latest | — | Query Postgres, Snowflake, Delta from one client |
| VS Code | + Python, Docker, dbt Power User, Jupyter extensions | — | |

Set up per-project virtualenvs with `uv venv` — never install Spark/Airflow into your system Python.

**Java sanity check:** `java -version` must show 17. Spark 3.5 on JDK 21 will throw obscure reflection errors.

---

## 3. Cloud accounts to create (all free tier)

| Service | Tier | What you get | Signup notes |
|---|---|---|---|
| **GitHub** | Free | Repo + Actions CI (2000 min/mo) | Enable branch protection on `main` — talk about it in interviews |
| **Databricks Free Edition** | Free forever | Serverless Spark, Unity Catalog, Jobs, notebooks, SQL warehouse | Sign up at databricks.com. Community Edition is the older/limited option; prefer Free Edition. **Assume tier limits — always keep local Docker Spark working as fallback.** |
| **Snowflake Trial** | 30 days, $400 credits | Full Enterprise features | **Start this on Week 6, not Week 1** — don't burn the clock. Choose AWS + a region near you. Set every warehouse to XS with `AUTO_SUSPEND = 60`. |
| **Cloudflare R2** | 10 GB storage, zero egress | S3-compatible cloud lake | Alternative: AWS S3 free tier (5 GB, 12 months) or Backblaze B2 (10 GB) |
| **Confluent Cloud** *(optional)* | $400 credits | Managed Kafka + Schema Registry | Only if you want a *managed* Kafka story. Redpanda local is enough. |
| **Streamlit Community Cloud** | Free | Public dashboard hosting | Deploys straight from your GitHub repo |
| **Kaggle** | Free | Datasets + API token | Needed for Olist / retail datasets |
| **Open-Meteo / Nager.Date / exchangerate.host / FRED** | Free, mostly keyless | External signal APIs | FRED needs a free API key |

Store all credentials in a `.env` file. `.env` goes in `.gitignore` on day one. Commit a `.env.example` with keys but no values. If a secret ever lands in git history, rotate it — don't just delete the file.

---

## 4. The local stack (Docker Compose)

You will build **two compose files**, one per project. Don't run both simultaneously on 16 GB.

### Project 1 — batch stack

| Service | Image | Port | Role |
|---|---|---|---|
| `postgres-oltp` | `postgres:16` | 5432 | Simulated source OLTP system |
| `postgres-meta` | `postgres:16` | 5433 | Airflow metadata DB (keep separate — real teams do) |
| `minio` | `minio/minio` | 9000/9001 | S3-compatible data lake |
| `minio-init` | `minio/mc` | — | One-shot job creating buckets `landing/bronze/silver/gold` |
| `airflow-*` | `apache/airflow:2.9` | 8080 | webserver, scheduler, triggerer, worker |
| `spark-master` / `spark-worker` | `bitnami/spark:3.5` | 8081 | Local Spark cluster (fallback to Databricks) |
| `sftp` | `atmoz/sftp` | 2222 | Simulated supplier drop zone |
| `streamlit` | custom | 8501 | Dashboard |

### Project 2 — streaming stack (adds)

| Service | Image | Port | Role |
|---|---|---|---|
| `redpanda` | `redpandadata/redpanda` | 9092 | Kafka-compatible broker |
| `redpanda-console` | `redpandadata/console` | 8090 | Topic/consumer-group UI |
| `schema-registry` | bundled with Redpanda | 8081 | Avro schema contracts |
| `kafka-connect` + Debezium | `debezium/connect` | 8083 | Postgres WAL → Kafka CDC |
| `postgres-oltp` | `postgres:16` | 5432 | **Must run with `wal_level=logical`** for CDC |
| `redis` *or* `postgres-serving` | — | 6379 / 5434 | Low-latency serving layer for the live dashboard |
| `prometheus` + `grafana` | — | 9090 / 3000 | Lag, throughput, batch duration dashboards |

**Compose design rules to follow:**
- Named volumes for every stateful service — never bind-mount database data dirs.
- Healthchecks + `depends_on: condition: service_healthy`. Debezium starting before Postgres is ready is the #1 wasted evening.
- One shared user-defined bridge network so containers resolve each other by service name.
- Pin image tags. Never `:latest`.
- Set memory limits per service so a Spark OOM doesn't take down Docker.
- Put non-secret config in `.env`, secrets in Docker secrets or a mounted `.env` that's gitignored.

---

## 5. Setup order (do not reorder)

**Phase A — Foundations (Week 1)**
1. WSL2/Linux ready, Docker installed, `docker run hello-world` passes.
2. Python 3.11 venv per project via `uv`. `pyspark`, `delta-spark`, `pandas`, `pyarrow`, `requests`, `pydantic`, `pytest`, `python-dotenv`.
3. Bring up `postgres-oltp` + `minio`. Create buckets. Verify with `mc ls` and DBeaver.
4. Verify local Spark can read/write Delta to MinIO — this is the single most common blocker. You need `hadoop-aws` + `aws-java-sdk-bundle` JARs matching your Hadoop version, plus `fs.s3a.endpoint`, `path.style.access=true`, and the Delta extension configs. **Get this working before anything else.**
5. Airflow up via Astro CLI (`astro dev init`) or the official compose file. Log in, run the example DAG.

**Phase B — Data (Week 2)**
6. Download the public datasets (see project READMEs). Store raw downloads outside git.
7. Write the synthetic data generator (Faker + seeded RNG) to amplify to target volume.
8. Populate the OLTP Postgres, the SFTP drop, and the landing bucket.

**Phase C — Compute (Weeks 3–5)** — bronze → silver → gold.

**Phase D — Warehouse (Week 6)** — *only now* start the Snowflake trial. Create the account, then: warehouses (`WH_LOAD_XS`, `WH_TRANSFORM_XS`, `WH_BI_XS`), databases (`RAW`, `ANALYTICS`), schemas, roles (`LOADER`, `TRANSFORMER`, `REPORTER`), a storage integration / external stage to R2 or S3, and file formats. Then `dbt init`, configure `profiles.yml` (outside the repo, at `~/.dbt/`), `dbt debug`.

**Phase E — Orchestration (Week 7)**, **Phase F — Hardening + dashboard (Week 8)**.

**Phase G — Streaming (Weeks 9–12)** — Redpanda first, then producers, then Debezium, then Structured Streaming, then serving + dashboard, then chaos.

---

## 6. Configuration you'll get wrong the first time (pre-empt these)

- **Spark + S3A:** you need consistent versions of `hadoop-aws` and the AWS SDK; mismatches produce `NoSuchMethodError`. Use `spark.jars.packages` and let Ivy resolve, or bake JARs into your image.
- **Delta on Spark:** set `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension` and `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`, or Delta silently behaves like Parquet.
- **Airflow + Spark:** don't run Spark inside the Airflow worker for real workloads. Submit to the Spark cluster (`SparkSubmitOperator`) or to Databricks (`DatabricksRunNowOperator`). Airflow orchestrates; it does not compute. Interviewers check for this.
- **Postgres for CDC:** `wal_level=logical`, `max_replication_slots`, `max_wal_senders`, and a publication + replication-slot for Debezium. An unconsumed slot will fill your disk — know this failure mode.
- **Timezones:** run everything in UTC. Store UTC, convert at the presentation layer only. Airflow DAGs use `logical_date`, not `datetime.now()`.
- **Snowflake credits:** `AUTO_SUSPEND = 60`, `AUTO_RESUME = TRUE`, resource monitors with a hard quota. An XL warehouse left running overnight ends your trial.
- **Docker disk:** Delta history + Spark shuffle spill will fill your disk. `docker system prune` regularly; set a retention policy for Delta `VACUUM`.

---

## 7. Repository hygiene from commit #1

- `.gitignore`: `.env`, `*.parquet`, `data/`, `spark-warehouse/`, `logs/`, `.venv/`, `target/`, `dbt_packages/`, `__pycache__/`, `.DS_Store`, checkpoints.
- `pre-commit` hooks: `ruff` (lint + format), `sqlfluff` (SQL), `detect-secrets`, `nbstripout`.
- GitHub Actions CI: on PR run `ruff`, `pytest` unit tests, `sqlfluff lint`, `dbt parse` and `dbt build` against a small seeded target. A green CI badge on a data repo is rare and impressive.
- Conventional commits (`feat:`, `fix:`, `docs:`, `perf:`). Your commit history is part of the portfolio.
- `docs/decisions/NNNN-title.md` ADRs — one page each: Context / Options / Decision / Consequences.

---

## 8. Definition of done for the environment

You're ready to start Project 1 when all of these pass:

- [ ] `docker compose up -d` brings the batch stack to healthy in under 3 minutes
- [ ] Spark writes a Delta table to MinIO and reads it back, with a second write producing version 1
- [ ] Airflow scheduler picks up a DAG placed in `dags/` within 30 seconds
- [ ] Postgres OLTP has seeded schema + data, queryable from DBeaver
- [ ] `pytest` runs and finds your tests directory
- [ ] `.env` is gitignored and `.env.example` is committed
