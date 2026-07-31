# Performance, Bottlenecks, Failures & Observability — Questions **With Answers**

---

## Part 1 — Diagnosing slowness

### 1. "The pipeline that took 20 minutes now takes 3 hours. Go."

Answer as a **method**, not a guess:

1. **Did the data change or did the code change?** Check row counts, bytes read, file counts, and partition counts vs the last good run. Check the git log for the pipeline and for upstream schemas.
2. **Where is the time?** Airflow Gantt view → which task. Then Spark UI → which stage/job. Then within the stage: task duration distribution.
3. **Classify the bottleneck:**
   - *Skew* — max task time ≫ median (say, 18 min vs 20 s). One straggler.
   - *Shuffle* — huge shuffle read/write bytes; too many or too few partitions.
   - *Spill* — "Spill (Disk)" non-zero; memory pressure.
   - *I/O* — long scan time, huge number of small files, no partition pruning.
   - *Serialisation* — Python UDF time, `PythonRunner` in the plan.
   - *External* — source DB slow, S3 throttling (503s), warehouse queueing.
   - *Resource* — cluster shrank, autoscaling didn't trigger, noisy neighbour.
4. **Fix the top contributor only**, measure, repeat. Don't change five things at once.
5. **Prevent recurrence:** add a runtime regression test and an alert on task duration.

Most common real answer for "suddenly 9× slower": a small file explosion upstream, a new skewed key, or a broadcast that silently crossed the threshold and became a sort-merge join.

### 2. Checklist: what do you look at in the Spark UI, in order?

Jobs tab → longest job. Stages tab → longest stage → **Summary Metrics** table (min/25th/median/75th/max for duration, input, shuffle read, spill). If max ≫ median → skew. Then the SQL tab → the plan with per-node row counts and time. Then Executors tab → GC time (>10% of task time is a problem), failed tasks, memory usage. Then the Storage tab if you're caching.

### 3. What are the classic causes of a Spark job being slow that are *not* Spark's fault?

Source database can't serve the read (no index on the watermark column, single-threaded JDBC read), object store throttling or listing cost on millions of files, network egress limits, a downstream sink that accepts 100 rows/sec, cluster autoscaling delay, and spot instance preemption.

### 4. How do you tune a JDBC read from a source database?

Use `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions` so Spark issues N parallel range queries — otherwise it's one connection and one core. Choose a partition column that's indexed and evenly distributed (a sequential ID is often skewed if there were bulk loads — check). Set `fetchSize` (default is often 10 rows — a huge win to raise it). Push down the filter in the query, not after. Cap `numPartitions` so you don't DDoS the source; read from a replica; and for very large tables, prefer exporting to files or using CDC instead of JDBC entirely.

### 5. Snowflake query is slow — walk through it.

Query Profile first. Then:
- **Partitions scanned ≈ total** with a selective filter → pruning isn't happening. Is the filter on a clustered/naturally-ordered column? Is it wrapped in a function? Is it a non-deterministic expression?
- **Bytes spilled to remote storage** → out of memory; scale up (not out), reduce the working set, or split the query.
- **Exploding join** (rows out ≫ rows in) → duplicate join keys causing fan-out.
- **Queued time high** → concurrency; scale out with a multi-cluster warehouse.
- **Cartesian / nested loop** → missing join condition.
- Also: `SELECT *` on a wide table, sorting more than necessary, `DISTINCT` on high-cardinality data, and window functions over an unpartitioned huge set.

### 6. What is the small-files problem and how do you detect it early?

Symptoms: task count far exceeding data volume, long "listing files" time, high metadata cost. Detect by tracking **average file size per partition** as a metric in your pipeline and alerting when it drops below ~32 MB. Prevention: control output partitions before write, compact on a schedule (`OPTIMIZE`), don't over-partition, and use a longer streaming trigger interval.

### 7. How do you choose between scaling up and scaling out?

Scale **up** when a single task/query can't fit in memory (spill, OOM) or when the work isn't parallelisable. Scale **out** when work is parallel and you're CPU-bound, or when concurrency is the issue. Test the assumption: if doubling resources doesn't roughly halve runtime, you have a serialisation point (skew, a single-threaded stage, a source or sink limit) and adding resources is just burning money — say this explicitly, it's the point of the question.

---

## Part 2 — Silent failures (the highest-signal topic)

### 8. What is a silent failure and why is it worse than a crash?

A crash pages you. A silent failure publishes wrong data that people make decisions on for weeks. Examples:
- Job succeeds but processed 0 rows (source moved / permissions changed / empty file).
- Job succeeds but processed 10% of rows (partial upstream load, a filter that now excludes valid data).
- A join that silently became an inner join and dropped unmatched facts.
- A schema change where a new column is ignored, or values land in the wrong column after a positional read.
- Timezone shift making a day's data land in the wrong partition.
- Deduplication that removes legitimate rows because the key definition changed.
- A `MERGE` that updates the wrong rows because the key isn't actually unique.
- Currency/unit change upstream (prices switch from cents to dollars).
- A truncated string column silently cutting values at the max length.
- Late data arriving after the aggregate ran, so the number is right today and wrong tomorrow — with no alert either way.

### 9. How do you detect silent failures systematically?

Six categories of check — say all six:

| Check | Detects |
|---|---|
| **Freshness** — max event/load timestamp vs SLA | source stopped, DAG not scheduled |
| **Volume** — row count vs rolling median with a tolerance band | partial loads, over-filtering, duplicates |
| **Schema** — observed columns/types vs contract | drift, positional shifts |
| **Distribution** — null rate, distinct count, min/max/mean per column vs history | unit changes, truncation, frozen values, corrupted joins |
| **Referential/business rules** — orphan FKs, impossible sequences, negative amounts | join and logic errors |
| **Reconciliation** — source aggregate vs target aggregate | anything the above missed |

Run them **at every layer**, store results in a `dq_results` table, and trend them. Alert on trend breaks, not just hard thresholds — a slow 5%/week decline never trips a static threshold.

### 10. How would you catch "the join silently dropped rows"?

Assert row counts around the join: for an expected 1:1 or N:1 join, `count(after) == count(before)`. For dimension joins, assert the percentage of facts mapping to the `Unknown` key stays below a threshold. Add a `relationships` test in dbt. And log the count of anti-join rows every run so you see the trend, not just a pass/fail.

### 11. What do you monitor for a pipeline, concretely?

**Job-level:** success/failure, duration (with a trend and an anomaly alert), retry count, SLA misses, queue time, cost per run.
**Data-level:** rows in / rows out / rows quarantined per stage, freshness, quality pass rate, file sizes.
**Stream-level:** consumer lag per partition, input rate vs processing rate, batch duration vs trigger interval, watermark lag, state store size, DLQ rate.
**Platform-level:** cluster utilisation, spill, GC, credits consumed by workload.

Then: page on things that need a human *now* (SLA breach on a critical dataset, pipeline down), ticket on things that need a human today, dashboard everything else. Alert fatigue kills observability faster than no alerts.

### 12. What's your incident response process for a data issue?

1. **Assess blast radius** using lineage — which downstream tables, dashboards, models, and external consumers are affected?
2. **Stop the bleeding** — pause dependent pipelines, mark the dataset as stale/quarantined so consumers see a warning rather than silently reading bad data.
3. **Communicate** — notify known consumers with what's wrong, what's affected, and the ETA. Before you fix it.
4. **Fix and backfill** idempotently; validate with reconciliation.
5. **Re-publish** and confirm downstream refresh.
6. **Blameless postmortem** — root cause, why detection took as long as it did, and one concrete preventive change (usually a new check or a contract).

The step people forget is #2 — a "stale" flag on the table. Say it.

---

## Part 3 — Robustness patterns

### 13. How do you make a pipeline idempotent? (asked constantly)

Deterministic keys + convergent writes + deterministic inputs + no repeated side effects. Concretely: derive the processing window from `logical_date`; write with `MERGE` on a business key or overwrite a partition scope (`replaceWhere`, `INSERT OVERWRITE PARTITION`); never blind-append; tag every row with `_batch_id` so a bad batch can be surgically removed; make external side effects (alerts, emails, API calls) dedupe on a deterministic id. **Test:** run the task three times and assert the target is identical each time.

### 14. Exactly-once — is it real?

Exactly-once *delivery* across a network is impossible in general (the two-generals problem). What's achievable is **exactly-once processing semantics**: at-least-once delivery plus idempotent or transactional application, so the observable effect is as if each message were processed once. In Spark Streaming that's checkpointed offsets + an idempotent sink (Delta MERGE, or `txnAppId`/`txnVersion`). In Kafka Streams it's transactions. Saying it this way — "at-least-once delivery + idempotent sink = effectively exactly-once" — is the answer they want.

### 15. How do you handle schema evolution end-to-end?

Classify the change: **compatible** (add a nullable column, widen a type, add an enum value) → auto-merge, log a schema-change event, continue. **Breaking** (drop a column, narrow/change a type, rename, change semantics) → fail at the contract gate, alert the producer, quarantine the batch, and require a version bump.

Enforce at four points: producer CI, schema registry compatibility mode, ingest-time validation, and warehouse tests. Maintain a schema history table so you can answer "when did this column appear and what did it look like before". And note the sneakiest case: a **semantic** change with no schema change (the same column now means something different) — only distribution monitoring and a good relationship with the producing team catch that.

### 16. How do you handle late-arriving data in batch and in streaming?

**Batch:** separate `event_date` from `ingest_date`; write late rows into their correct event partition; make downstream aggregates recompute a lookback window (e.g. last 7 days) rather than only the current day; monitor the lateness distribution so the lookback window is evidence-based, not a guess.

**Streaming:** watermark set from the measured p99 lateness; `dropDuplicatesWithinWatermark`; route events dropped as too-late to a `late_events` table (never silently discard); reconcile with the batch layer periodically. Explicitly state the trade-off: longer watermark = more completeness, more state, more latency in append mode.

### 17. How do you handle a poison message?

Never let one bad record kill the stream. Wrap deserialisation/parsing so failures are routed to a DLQ with full context (payload, topic/partition/offset, error class, schema id, timestamp) while good records continue. Alert on DLQ rate (a single message is noise; 5% is an incident). Build a **DLQ replay tool** — the DLQ is worthless if nobody can reprocess from it after the fix. Cap retries so you don't hot-loop on the same record.

### 18. Your streaming job's state keeps growing until it OOMs. Diagnose.

Causes: no watermark on a stateful operator; a watermark longer than needed; unbounded `dropDuplicates` instead of `dropDuplicatesWithinWatermark`; `flatMapGroupsWithState` without a timeout, or with keys that never receive a terminating event; a stream-stream join without a time-range condition; unbounded key cardinality (e.g. keying by session id forever).

Fixes: add/tighten watermarks; set explicit state timeouts and remove state on completion; switch to the RocksDB state store with changelog checkpointing; reduce key cardinality; and monitor `stateOperators.numRowsTotal` as a first-class metric with an alert on monotonic growth.

### 19. How do you test a data pipeline?

- **Unit** — pure transformation functions on tiny fixtures; parsers; SCD logic; rule predicates. Fast, no cluster.
- **Integration** — end-to-end on a small dataset through the real stack in Docker.
- **Contract** — schema compatibility tests in CI.
- **Data quality** — expectations on real data (this is testing the *data*, not the *code* — different thing, both needed).
- **Regression / golden file** — freeze an input day and its expected output; any diff fails CI.
- **Chaos** — deliberate failure injection (see the matrix in `ARCHITECTURE.md` D.1).
- **Performance** — a benchmark job with a recorded baseline; fail if runtime regresses >20%.
- **Idempotency** — run twice, assert identical.

Say the distinction clearly: *code tests* prove the logic is right; *data tests* prove today's data is right. Passing unit tests tells you nothing about whether the source sent you garbage.

### 20. How do you do zero-downtime deployment of a pipeline change?

Blue-green on the data: build the new version into a parallel table, run both for a period, reconcile automatically, then swap the consumer-facing view atomically. Keep the old table for a rollback window. For streaming: run the new job on a new consumer group / checkpoint from a known offset, compare outputs, then cut over and retire the old one. Never mutate a checkpoint directory in place across an incompatible code change — Spark will either fail or, worse, restore incompatible state.

### 21. What's your rollback plan when you publish bad data?

Delta/Iceberg **time travel + `RESTORE`** to the last good version, or Snowflake time travel / zero-copy clone taken before the run. This is why you snapshot before a destructive deployment. Then: notify consumers, backfill correctly, and verify with reconciliation. Retain enough versions for your realistic detection lag — if you typically find issues in 3 days, 1-day retention is useless.

---

## Part 4 — Cost

### 22. Where does the money actually go, and how do you cut it?

Typical distribution: idle/oversized compute, full-refresh transformations that should be incremental, over-frequent scheduling, unpruned scans, small-file overhead, redundant copies of the same data, retention of data nobody queries, and dev/test environments left running.

Method: **measure per workload first** (query tags, cluster tags, per-model attribution). Then attack the top 5 by cost, not by ease. Typical wins: auto-suspend, right-sizing, converting to incremental, adding pruning/clustering where profiled, deleting unqueried datasets, tiering storage, and moving batch jobs off interactive clusters.

State the principle: **cost is a design constraint, not a cleanup task.** A pipeline that costs 10× more than the value of its output should be deleted, not optimised.

### 23. How do you decide whether an optimisation is worth doing?

Compare engineering hours × loaded cost against the monthly saving and the risk of regression. A 40% saving on a $50/month job is not worth a day of work; a 10% saving on a $30k/month job is worth a week. Also weigh non-monetary value: a job that finishes 2 hours earlier may unblock a business SLA, which is worth more than the credits.

---

## Part 5 — Rapid-fire answers to memorise

| Question | Answer |
|---|---|
| Repartition vs coalesce | Repartition = full shuffle, even distribution, can increase or decrease. Coalesce = no shuffle, merges, only decreases, can skew and can reduce upstream parallelism. |
| `groupByKey` vs `reduceByKey` | `reduceByKey` pre-aggregates on the map side → far less shuffle. `groupByKey` ships everything. (DataFrame API does this for you.) |
| Why is `count()` on Parquet fast but on CSV slow | Parquet stores row counts in footer metadata; CSV must be fully read and parsed. |
| Broadcast join limit | Default 10 MB (`autoBroadcastJoinThreshold`); driver must hold it; too large → driver OOM or slow broadcast. |
| Why avoid `collect()` | Pulls all data to the driver → OOM. Use `take`, `limit`, aggregate, or write out. |
| Bucketing vs partitioning | Partitioning = directory pruning on low-cardinality columns. Bucketing = fixed hash buckets on a join/group key, enabling shuffle-free joins between co-bucketed tables. |
| When does predicate pushdown fail | When the filter is wrapped in a non-deterministic or unsupported function, applied after a shuffle, or on a data source that doesn't support it. |
| What does `OPTIMIZE` do | Compacts small files into larger ones; with `ZORDER`, co-locates related values to tighten min/max stats for skipping. |
| What does `VACUUM` do, and the risk | Deletes files no longer referenced beyond the retention window; too-short retention breaks time travel and can break concurrent long-running readers. |
| Watermark in one sentence | A bound on lateness that lets the engine finalise windows and drop state. |
| Checkpoint contents | Offsets (WAL), commits, state store, and metadata — it's the identity of the query; you cannot share it between queries. |
| Why is `dropDuplicates` dangerous on a stream | Without a watermark it keeps every key forever → unbounded state. |
| Difference between at-least-once and exactly-once sink | At-least-once may write a row twice; an idempotent sink makes the second write a no-op. |
| First thing to check when a DAG doesn't run | `start_date`/`catchup`/`schedule`, whether the DAG is paused, and scheduler parse errors — in that order. |
| Why not compute in the Airflow worker | No horizontal scale, blocks slots, couples orchestration to compute, and one heavy task can take down the scheduler host. |
| Best single metric for pipeline health | Freshness of the output dataset against its SLA — it captures scheduling, runtime, and data-arrival failures in one number. |
