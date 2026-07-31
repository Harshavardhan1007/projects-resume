# Spark Architecture & Internals — Questions **With Answers**

---

## 1. Walk me through Spark's architecture.

**Driver** runs your `main`, builds the logical plan, and hosts the `SparkContext`/`SparkSession`. It converts the plan into a DAG of stages, schedules tasks, and tracks results. **Cluster manager** (YARN, Kubernetes, Standalone, Databricks) allocates resources. **Executors** are JVM processes on worker nodes; each runs tasks in slots (one slot per core) and holds cached data in memory/disk.

Execution hierarchy: **Job** (one action) → **Stages** (split at shuffle boundaries) → **Tasks** (one per partition within a stage). Narrow transformations (`map`, `filter`, `select`, `withColumn`) pipeline within a stage. Wide transformations (`groupBy`, `join`, `repartition`, `distinct`) require a shuffle and start a new stage.

Key point to say out loud: *the driver is a single point of failure and a bottleneck — anything that pulls data to the driver (`collect`, large broadcasts, huge plans) is a design smell.*

## 2. Transformations vs actions; what is lazy evaluation buying you?

Transformations build a plan and return a new DataFrame; nothing executes. Actions (`count`, `collect`, `write`, `show`, `take`) trigger execution. Laziness lets Catalyst see the *whole* pipeline and optimise across it: predicate pushdown, column pruning, constant folding, filter reordering, join reordering, combining projections. If Spark executed eagerly, none of that would be possible.

## 3. Explain Catalyst and Tungsten.

**Catalyst** is the query optimiser, working in four phases: parse to an *unresolved logical plan* → resolve against the catalog to a *logical plan* → apply rule-based and cost-based optimisation to an *optimised logical plan* → generate one or more *physical plans* and pick one by cost. Key optimisations: predicate pushdown into the data source, column pruning, partition pruning, constant folding, null propagation, join reordering (CBO with stats).

**Tungsten** is the execution engine: off-heap memory management with binary row format (`UnsafeRow`) so it avoids JVM object overhead and GC, cache-aware data structures, and **whole-stage code generation** — it fuses a chain of operators into a single generated Java function to remove virtual call overhead and keep data in CPU registers. You can see it in `explain` as `WholeStageCodegen`.

## 4. RDD vs DataFrame vs Dataset — and why do we still care about RDDs?

RDD: distributed collection of JVM objects, no schema, no Catalyst, full control. DataFrame: `Dataset[Row]` with a schema, optimised by Catalyst and Tungsten. Dataset: typed, compile-time safe, JVM languages only.

Use DataFrames/Spark SQL for ~everything — you get the optimiser. Drop to RDD only for low-level control (custom partitioners, zipping partitions, non-tabular data). In PySpark, RDDs are especially costly because data crosses the Python/JVM boundary with pickling.

## 5. What exactly is a shuffle and why is it expensive?

A shuffle redistributes data across partitions so that all rows with the same key land in the same partition. Map-side tasks write partitioned, sorted files to local disk; reduce-side tasks fetch them over the network. It costs **disk I/O + serialisation + network + often sorting**, and it's a stage barrier — the next stage can't start until it completes.

Reduce shuffles by: broadcasting small sides of joins, pre-bucketing tables on the join key, filtering and pruning columns before the shuffle, aggregating before joining, avoiding needless `repartition`, and using `reduceByKey`-style pre-aggregation rather than `groupByKey`.

## 6. Explain Spark's join strategies and how it chooses.

| Strategy | When chosen | Cost |
|---|---|---|
| **Broadcast Hash Join** | One side < `spark.sql.autoBroadcastJoinThreshold` (default 10 MB) or hinted | No shuffle of the big side; small side copied to every executor. Fastest when applicable. |
| **Shuffle Hash Join** | One side much smaller and fits in memory per partition, `preferSortMergeJoin=false` | Shuffles both, builds a hash map per partition. No sort. |
| **Sort Merge Join** | Default for large–large equi-joins | Shuffles + sorts both sides, then merges. Robust, memory-friendly. |
| **Broadcast Nested Loop Join** | Non-equi joins with a small side | O(n·m) — a red flag if you see it on big data. |
| **Cartesian** | Cross join / missing join condition | Almost always a bug. |

Selection is based on statistics + hints + configs. If you see `BroadcastNestedLoopJoin` or `CartesianProduct` in a plan on large tables, stop and fix the join condition.

## 7. What is AQE and what does it actually do?

Adaptive Query Execution (`spark.sql.adaptive.enabled`, default on since 3.2) re-optimises the plan **at runtime** using real shuffle statistics:
- **Coalescing shuffle partitions** — merges tiny post-shuffle partitions so you don't run 2000 tasks each processing 1 MB.
- **Switching join strategy** — if a side turns out smaller than estimated, converts a sort-merge join to a broadcast join.
- **Skew join handling** (`skewJoin.enabled`) — detects partitions far larger than the median and splits them into sub-partitions, replicating the matching side.

AQE removes most of the pain of hand-tuning `spark.sql.shuffle.partitions`, but it doesn't fix skew caused by an aggregation, and it can't help if statistics are hopeless. Still tune the source data layout.

## 8. Explain data skew: detection, causes, fixes.

**Detect:** in the Spark UI stage view, compare the max task duration / shuffle read size against the median — a 10–100x gap is skew. One straggler task while all others finished is the signature. Alternatively `df.groupBy(key).count().orderBy(desc("count"))`.

**Causes:** natural power-law keys (a mega-store, a top driver), null/default keys (`-1`, `''`, `unknown`) collapsing into one partition, low-cardinality partition keys.

**Fixes, in order of preference:**
1. Filter out or handle nulls/sentinels separately — often 80% of the skew.
2. Enable AQE skew join.
3. **Broadcast** the small side to eliminate the shuffle entirely.
4. **Salting:** append `rand() % N` to the hot key on the big side; explode the small side into N copies with each salt value; join on `(key, salt)`; then aggregate away the salt. Explain the cost: the small side becomes N× larger.
5. **Split strategy:** process hot keys and cold keys as two separate jobs and union.
6. Re-key or pre-aggregate upstream so the skew never reaches the join.

## 9. Explain Spark memory management.

Executor JVM memory splits into:
- **Reserved** (~300 MB).
- **Unified memory** = `(executor memory − reserved) × spark.memory.fraction` (default 0.6), split between **execution** (shuffle, sort, join hash tables) and **storage** (cache) by `spark.memory.storageFraction` (default 0.5). These borrow from each other: execution can evict cached blocks, storage cannot evict execution.
- **User memory** — your data structures, UDF objects.
- **Off-heap** (`spark.memory.offHeap.enabled/size`) — Tungsten binary storage, avoids GC.
- **Overhead** (`spark.executor.memoryOverhead`) — JVM internals, and **the Python worker processes in PySpark**. This is why PySpark OOMs are so often "container killed by YARN" — you starved the overhead, not the heap.

Spill: when execution memory is exhausted, Spark spills sorted data to disk. Spilling isn't a failure but it's slow — visible in the UI as "Spill (Memory)/(Disk)".

## 10. How do you size executors?

Rule of thumb: **~5 cores per executor** (beyond that HDFS/object-store throughput and JVM contention degrade), memory such that each core gets ~2–4 GB of usable memory for your partition size, plus 10–15% overhead (more for PySpark).

Worked example: a 5-node cluster with 16 cores / 64 GB each. Reserve 1 core + 1 GB per node for the OS/daemon → 15 cores, 63 GB. With 5 cores/executor → 3 executors per node → 15 executors total, ~21 GB per executor → set `executor-memory ≈ 18g`, `memoryOverhead ≈ 3g`. Total parallelism = 15 × 5 = 75 task slots → set `spark.sql.shuffle.partitions` around 150–225 (2–3×).

Anti-patterns: one fat executor per node (GC pauses, no parallelism for broadcast), or 1-core executors (broadcast copies and shuffle connections explode).

## 11. How many partitions should I have, and how do I control them?

Target **100–200 MB per partition** in memory. Too few → underutilised cores, OOM; too many → scheduling overhead dominates (each task has ms-level overhead, and thousands of tiny tasks kill you).

Controls: `spark.sql.files.maxPartitionBytes` (read side), `repartition(n)` / `repartition(col)` (full shuffle, even distribution), `coalesce(n)` (no shuffle, merges partitions, can create skew and reduce upstream parallelism), `spark.sql.shuffle.partitions` (post-shuffle count), and AQE coalescing.

`repartition` vs `coalesce`: use `coalesce` only to *reduce* partitions right before a write when data is already balanced; note it pushes back through the DAG and can reduce the parallelism of upstream stages — `repartition` doesn't.

## 12. cache vs persist vs checkpoint.

`cache()` = `persist(MEMORY_AND_DISK)`. `persist(level)` lets you choose (`MEMORY_ONLY`, `MEMORY_AND_DISK`, `DISK_ONLY`, `_SER`, `_2` for replication). Both keep **lineage** — if a partition is lost it's recomputed.

`checkpoint()` writes to reliable storage and **truncates lineage**. Necessary for very long iterative lineages (which blow up the plan and recovery cost) and mandatory for streaming state recovery.

Cache only when a DataFrame is reused ≥2 times *and* fits comfortably; otherwise you evict useful execution memory and can make things slower. Always `unpersist()`. In practice, writing an intermediate Delta table is often better than caching — it's durable, inspectable, and reusable across jobs.

## 13. What does `explain()` tell you and what do you look for?

`explain(True)` shows parsed → analyzed → optimized logical plan → physical plan. Read the **physical plan bottom-up**. Look for:
- `FileScan parquet ... PushedFilters: [...], PartitionFilters: [...]` — is the filter actually pushed down? Are partitions pruned?
- The number of columns in `ReadSchema` — is column pruning working?
- Join node type (`BroadcastHashJoin` vs `SortMergeJoin` vs `BroadcastNestedLoopJoin`).
- `Exchange hashpartitioning(...)` nodes — each is a shuffle; count them and ask if each is necessary.
- `WholeStageCodegen` boundaries — operators outside codegen (e.g. Python UDFs) break the fusion.
- `AdaptiveSparkPlan isFinalPlan=true` after execution shows what AQE actually did.

## 14. Why are Python UDFs slow, and what are the alternatives?

A Python UDF serialises each row from the JVM to a Python worker process, executes row-by-row in Python, and serialises back. That's per-row pickling plus an opaque black box Catalyst can't optimise or push down.

Alternatives in order: (1) native Spark SQL functions — always first choice; (2) **pandas/Arrow UDFs**, which transfer columnar batches via Arrow and execute vectorised pandas code — typically 3–100× faster; (3) `mapInPandas`/`applyInPandas` for batch-level logic like ML inference; (4) a Scala/Java UDF registered for SQL if you truly need custom logic at full speed.

## 15. Spark on Kubernetes vs YARN vs Databricks — how do you choose?

YARN: mature, co-located with HDFS, good for on-prem Hadoop estates. Kubernetes: container-native, better isolation, easier CI/CD and multi-tenancy, dynamic allocation with the shuffle-tracking approach; now the default direction. Databricks/EMR/Dataproc: managed — you trade cost and some control for zero ops, autoscaling, optimised runtimes (Photon), and integrated catalog. For a small team, managed wins almost every time; say that.

## 16. Explain speculative execution, dynamic allocation, and fault tolerance.

**Fault tolerance:** RDD/DataFrame lineage lets Spark recompute lost partitions. A failed task is retried (`spark.task.maxFailures`, default 4); a failed stage is retried; a failed *driver* kills the job unless you run in cluster mode with supervision.

**Speculative execution** (`spark.speculation`) launches duplicate copies of unusually slow tasks and takes the first to finish — good for heterogeneous/flaky hardware, bad for skew (it just re-runs the same huge task) and dangerous with non-idempotent writes.

**Dynamic allocation** adds/removes executors based on pending tasks. Needs an external shuffle service (or shuffle tracking on K8s) so shuffle files survive executor removal. Great for spiky workloads and cost, but adds latency on scale-up.

## 17. What is the small files problem and how do you solve it?

Each file becomes at least one task; metadata listing dominates; object stores charge per request. 100k × 1 MB files can be 10× slower than 1k × 100 MB files with the same bytes.

Solutions: `repartition`/`coalesce` before write to hit 128 MB–1 GB files; Delta `OPTIMIZE` / auto-compaction; avoid over-partitioning (don't partition by high-cardinality columns); on streaming, use a longer trigger interval or a compaction job; use `spark.sql.files.maxPartitionBytes` and `openCostInBytes` to influence how the reader groups small files.

## 18. What are Spark's data source read optimisations?

**Partition pruning** — skip directories based on partition-column filters (only works if the filter is directly on the partition column, not wrapped in a function). **Predicate pushdown** — Parquet/ORC row-group and page-level statistics let the reader skip data. **Column pruning** — only requested columns are read from columnar files. **Data skipping** (Delta) — min/max stats per file in the transaction log, made effective by Z-ordering/clustering. **Bucket pruning** — with bucketed tables, only relevant buckets are read.

## 19. Broadcast variables and accumulators.

**Broadcast variable**: a read-only value shipped once per executor rather than once per task — used for lookup tables and by broadcast joins. Watch driver memory when creating them and executor memory when holding them.

**Accumulator**: a write-only-from-tasks counter aggregated at the driver — used for metrics like "rows quarantined". Caution: they're only exactly-once inside actions; with task retries or speculative execution a non-idempotent accumulator can over-count, so don't use them for business-critical numbers.

## 20. How do you debug a Spark job that's failing intermittently with OOM?

1. Which OOM — driver or executor? Driver OOM usually means `collect`, a huge broadcast, or a plan with tens of thousands of partitions/columns.
2. Executor OOM: check the UI for skew (one giant task), for a broadcast that grew past the threshold, for a `groupByKey`/`collect_list` accumulating a huge array per key, or for a cartesian/nested-loop join.
3. Check for PySpark overhead starvation (`memoryOverhead` too small).
4. Check spill metrics — heavy spill precedes OOM.
5. Fixes: increase partitions to shrink each one, fix skew, replace `collect_list` with an aggregate, disable/limit broadcast, raise overhead, use `MEMORY_AND_DISK` instead of `MEMORY_ONLY`.

## 21. Structured Streaming: how does it actually work?

The micro-batch engine treats the stream as an unbounded table. Each trigger, it reads the **offsets** available, writes them to the **write-ahead log** (`offsets/` in the checkpoint), plans and executes the batch as a normal Spark job, updates the **state store** for stateful operators, writes to the sink, and records a **commit**. On restart it reads the last committed batch and either replays it or resumes.

That gives **at-least-once** delivery to the sink. **Effective exactly-once** requires an idempotent or transactional sink — Delta with `foreachBatch` + MERGE, or the `txnAppId`/`txnVersion` idempotent-write mechanism.

## 22. Explain watermarks precisely.

A watermark is Spark's assertion: *"I will not accept events with an event time older than (max event time seen − watermark threshold)."* It exists to bound state — without it, deduplication state, window state and join state grow forever.

Trade-off: a longer watermark captures more late data but holds more state and delays `append`-mode output (a window can only be emitted once it can no longer receive input). A shorter watermark is cheaper and lower latency but drops more late events. Measure your actual late-event distribution and set the watermark at, say, the p99.9 — and route dropped-late events to a separate table rather than losing them silently.

## 23. Output modes and where each applies.

- **Append** — only new rows are emitted; required for file/Delta sinks; with aggregations it needs a watermark so windows can be finalised.
- **Update** — only rows whose value changed since the last trigger; good for upsert sinks (key-value store, Postgres).
- **Complete** — the entire result table is re-emitted every trigger; only viable for small aggregations, not for files.

## 24. Stream–static vs stream–stream joins.

**Stream–static**: the static side is re-resolved each micro-batch, so a Delta dimension update becomes visible on the next batch. Cheap, usually broadcast. Only certain join types are supported (e.g. right-outer against a static right side is not).

**Stream–stream**: Spark buffers both sides in state. You **must** define watermarks on both sides plus a time-range condition on the join, otherwise state is unbounded and outer joins can never emit their null-matched rows (Spark needs to know when it's safe to conclude "no match will ever arrive").

## 25. Stateful processing: `mapGroupsWithState` / `flatMapGroupsWithState` / `transformWithState`.

These give you arbitrary per-key state with your own update function. `mapGroupsWithState` emits one row per key per batch; `flatMapGroupsWithState` emits zero or many and supports `append` mode. `transformWithState` (newer) adds richer state types (value/list/map), multiple timers, and better evolution.

**Non-negotiable:** set a `GroupStateTimeout` (processing-time or event-time) and remove state when a key is done. The most common streaming production incident is unbounded state → state store bloat → checkpoint slowness → OOM.

Also: prefer the **RocksDB state store** for large state (keeps state off-heap, avoids GC death spirals) and enable **changelog checkpointing** to cut checkpoint latency.

## 26. Lambda vs Kappa architecture.

**Lambda**: separate batch and speed layers, results merged at serving. Pros: batch layer is the reliable source of truth and can reprocess history cheaply. Cons: two codebases implementing the same logic — they drift, and reconciliation is painful.

**Kappa**: one streaming pipeline; reprocessing means replaying the log from an earlier offset into a new version of the job. Pros: single codebase. Cons: needs long retention (or a lake replay source), and heavy historical reprocessing on a streaming engine can be expensive.

Modern pragmatic answer: a lakehouse with a single Delta/Iceberg table written by streaming and reprocessable by batch — the storage layer unifies them. Say that you've built both (Projects 1 and 2) and can compare.

## 27. Spark vs Flink — when would you actually pick Flink?

Spark Structured Streaming is micro-batch (sub-second at best, realistically seconds), with a mature batch story and one API for both. Flink is true event-at-a-time with millisecond latency, richer event-time and windowing semantics, better-integrated state with savepoints, and stronger exactly-once via distributed snapshots.

Pick Flink when you need sub-second latency, complex event processing/CEP, or very large keyed state with fine-grained control. Pick Spark when the team already runs Spark for batch, latency of seconds is fine, and you value one engine and one skill set. Be honest that this is a team-and-context decision, not a purity contest.

## 28. What's in the Delta transaction log, and how does it give ACID?

`_delta_log/` holds ordered JSON commit files (`000000.json`, `000001.json`, ...) with `add`/`remove` file actions, metadata, protocol, and per-file statistics (min/max/nullCount), plus periodic Parquet **checkpoints** to avoid replaying all commits.

- **Atomicity**: a commit is a single atomic file creation; readers only see complete commits.
- **Consistency/Isolation**: snapshot isolation — a reader pins a version. Writers use optimistic concurrency: read version N, write files, attempt to commit N+1; if someone else committed, re-check for conflicts and retry or fail.
- **Durability**: files on object storage.
- **Time travel**: read any version by reconstructing the file set at that commit.
- **Data skipping**: the per-file stats let Spark skip files without opening them — this is what Z-ordering makes effective.

## 29. Delta vs Iceberg vs Hudi.

All three give ACID, time travel and schema evolution on object storage. **Delta** — deepest Spark/Databricks integration, excellent MERGE, CDF, liquid clustering. **Iceberg** — best engine neutrality (Spark, Flink, Trino, Snowflake, BigQuery), hidden partitioning (you don't have to know the partition scheme to get pruning), true partition evolution, mature catalog model; broad industry momentum. **Hudi** — strongest for high-frequency upserts and incremental pulls (copy-on-write vs merge-on-read), record-level indexes; popular for CDC-heavy workloads.

Good interview answer: "I chose Delta for the Spark-native MERGE and CDF and because it's what the platform ships. If I were designing multi-engine or Trino-heavy, I'd pick Iceberg for hidden partitioning and engine neutrality — and I wrote an ADR on exactly that trade-off."

## 30. Z-ordering, liquid clustering, and partitioning — how do they relate?

**Partitioning** is physical directory layout — coarse, one or two low-cardinality columns, changes are expensive. **Z-ordering** is a multi-dimensional sort within files so min/max stats become tight for several high-cardinality columns at once, enabling file skipping; it's an `OPTIMIZE` operation you re-run as data changes. **Liquid clustering** replaces both for many cases: you declare clustering columns, the engine incrementally maintains layout, and you can change the clustering columns without rewriting the table — solving partition-evolution pain.

Rule: partition by the time column you always filter on (if the table is big enough), cluster/Z-order by the high-cardinality columns you filter and join on.
