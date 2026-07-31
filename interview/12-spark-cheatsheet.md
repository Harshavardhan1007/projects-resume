# Spark Cheat Sheet — Pattern → Approach → Talk Track

Covers the three Spark question shapes: **write it**, **explain it**, **fix it**.

---

## 0. The 10-second decision tree (coding questions)

```
"per group / for each key"            → Window(partitionBy).orderBy(...) + rank/lag/sum
"keep latest record per key"          → row_number() over (partition, order desc) == 1
"upsert / merge / SCD2"               → Delta MERGE INTO   (never overwrite-everything)
"only new data since last run"        → filter on watermark col, or Delta CDF / Autoloader
"nested JSON / array column"          → explode / explode_outer, then select nested fields
"array without exploding"             → higher-order fns: transform/filter/aggregate/exists
"wide ↔ long"                         → groupBy().pivot() / stack()
"small lookup table joined to big"    → broadcast(df) hint
"one key has most of the data"        → salting or AQE skew join
"row per day even if no data"         → build a date spine, crossJoin entities, left join facts
"dedupe a stream"                     → withWatermark + dropDuplicatesWithinWatermark
"per-key state machine on a stream"   → flatMapGroupsWithState + explicit timeout
"custom python logic on many rows"    → pandas UDF, never a plain python UDF
"write partitioned output"            → repartition(col) before write, partitionBy(col) on write
```

---

## 1. Core API map — what to reach for

| Need | Function |
|---|---|
| Rank / top-N per group | `Window.partitionBy().orderBy()` + `row_number/rank/dense_rank` |
| Previous / next row | `lag(col, n)`, `lead(col, n)` |
| Running total | `sum(col).over(w.rowsBetween(Window.unboundedPreceding, 0))` |
| Rolling by time | `w.orderBy(col.cast("long")).rangeBetween(-days*86400, 0)` |
| Conditional aggregation | `sum(when(cond, 1).otherwise(0))`, `count(when(...))` |
| Null handling | `coalesce`, `nvl`, `na.fill`, `na.drop(thresh=)` |
| Nested access | `col("a.b.c")`, `getItem`, `getField` |
| Explode arrays | `explode` (drops empty/null), `explode_outer` (keeps as null), `posexplode` (with index) |
| Flatten struct dynamically | iterate `df.schema` recursively building select expressions |
| Parse JSON string column | `from_json(col, schema)` — **always pass an explicit schema** |
| Parse Avro | `from_avro` with the registry schema |
| String → timestamp, multi-format | `coalesce(to_timestamp(c, f1), to_timestamp(c, f2), ...)` |
| Hash for dedupe/surrogate key | `sha2(concat_ws('||', cols...), 256)` — `concat_ws` handles nulls safely |
| Deterministic sampling | `sample(fraction, seed)` or filter on `pmod(hash(id), 100) < 1` |
| Pivot | `groupBy(a).pivot("b", ["x","y"]).agg(...)` — always pass the value list (avoids an extra job) |
| Array ops without explode | `transform`, `filter`, `aggregate`, `exists`, `array_contains`, `size` |
| Set ops | `union`/`unionByName(allowMissingColumns=True)`, `subtract`, `intersect` |
| Anti/semi join | `join(other, on, "left_anti" / "left_semi")` |
| Broadcast hint | `join(broadcast(small), on)` |
| Write files of the right size | `repartition(n)` or `repartition(col)` before `.write` |
| Read only new files | Autoloader (`cloudFiles`) or a processed-file registry |

**`concat_ws` vs `concat` for hashing:** `concat` returns null if any input is null, silently collapsing distinct rows into null hashes. `concat_ws` skips nulls. Mention this — it's a real production bug.

---

## 2. Pattern library (coding round)

### SP1 — Keep the latest record per key (dedupe)
```
w = Window.partitionBy("natural_key").orderBy(col("event_ts").desc(), col("_ingest_ts").desc())
df.withColumn("rn", row_number().over(w)).filter("rn = 1").drop("rn")
```
Two-level ordering for determinism. Say: "on a huge table I'd rather do this with a `MERGE` on the target than shuffle the whole history."

### SP2 — SCD Type 2 with Delta
```
1. stage incoming, compute record_hash over tracked attrs
2. join to target current rows; classify: NEW / CHANGED / UNCHANGED
3. build the "updates" set = CHANGED rows to close (set valid_to, is_current=false)
4. build the "inserts" set = NEW + CHANGED (new versions)
5. MERGE to close old versions, then a second write to insert new versions
```
Say the constraint out loud: **a single MERGE can't both update a matched row and insert a new row for the same key**, so it's two steps (or the union-with-null-key trick). That sentence alone signals you've actually done it.

### SP3 — Incremental read
Watermark-based: read the max processed value from an ops/control table, filter the source, process, then commit the new watermark **only after** a successful write.
Delta CDF: `spark.read.format("delta").option("readChangeFeed","true").option("startingVersion", v)` — gives you inserts/updates/deletes without diffing.
Files: Autoloader tracks processed files itself; otherwise maintain a processed-files table keyed by path + size + mtime.

### SP4 — Flatten nested JSON
Explicit schema at read (never infer in production). Then: `explode` arrays into rows, `select("struct.*")` to promote struct fields, repeat until flat. For unknown depth, write a recursive function that walks `df.schema` and returns a list of select expressions. Always keep the raw payload column in bronze so you can reprocess after a schema fix.

### SP5 — Broadcast join
`join(broadcast(dim), "key")`. Default auto-threshold is 10 MB (`spark.sql.autoBroadcastJoinThreshold`); raise it if the dim is, say, 200 MB and the driver/executors can hold it. Verify with `.explain()` showing `BroadcastHashJoin`. Failure mode to mention: broadcasting something too large → driver OOM or long broadcast time that's worse than the shuffle.

### SP6 — Skew join fix (salting)
```
1. identify hot keys: df.groupBy(key).count().orderBy(desc("count"))
2. big side:   add salt = (rand() * N).cast("int"), join key becomes (key, salt)
3. small side: explode across all N salt values (crossJoin with range(N))
4. join on (key, salt), then drop salt and aggregate
```
Cost: the small side becomes N× larger. Try in this order: **AQE skew join → broadcast → filter out null/sentinel keys → salt → split hot keys into a separate job**.

### SP7 — Window over a time range
Cast the timestamp to long seconds and use `rangeBetween(-6*86400, 0)` for a true 7-day window that's correct with missing days. `rowsBetween(-6, 0)` is only correct on a dense daily grid.

### SP8 — Date spine / dense grid
`spark.sql("select explode(sequence(to_date('2020-01-01'), to_date('2026-12-31'), interval 1 day)) as dt")`, then `crossJoin` the entity list, then `left join` the facts and `coalesce(metric, 0)`. Required for inventory snapshots, stockout detection, and rolling averages.

### SP9 — Idempotent write
- Partition-scoped: `.option("replaceWhere", "dt = '2026-07-31'").mode("overwrite")` — replaces exactly that slice.
- Key-based: `MERGE INTO target USING source ON keys WHEN MATCHED THEN UPDATE WHEN NOT MATCHED THEN INSERT`.
- Streaming: `foreachBatch` + MERGE, plus `txnAppId`/`txnVersion` so a replayed `batchId` is a no-op.
Never `mode("append")` for anything that can be re-run.

### SP10 — pandas UDF
Use for: ML inference, complex per-row logic that has no native equivalent, calling a library. Types: series→series (element-wise), iterator-of-series (expensive one-time setup like loading a model — initialise once per partition, not per batch), and `applyInPandas` (grouped map, whole group as a pandas DataFrame).
Say the mechanism: Arrow moves columnar batches to the Python worker, so the per-row serialisation cost of a normal UDF disappears. Typically 3–100× faster.

### SP11 — Reading 100k small files
`spark.sql.files.maxPartitionBytes` and `openCostInBytes` control how the reader groups files; Autoloader with notification mode avoids the listing cost; compact after landing. Say the real fix is upstream: don't produce them.

### SP12 — Quarantine bad rows
Read with `mode="PERMISSIVE"` + a `_corrupt_record` column (or `badRecordsPath`). Split into `good = filter(_corrupt_record.isNull())` and `bad = filter(isNotNull())`, write `bad` with the reason and the raw payload, and **continue the job**. Alert on the bad-row rate, not on the existence of a single bad row.

### SP13 — Structured Streaming skeleton
```
readStream(kafka, startingOffsets, maxOffsetsPerTrigger)
  → from_avro/from_json with explicit schema, failures → DLQ
  → withWatermark("event_ts", "10 minutes")
  → dropDuplicatesWithinWatermark(["event_id"])
  → join static dims (broadcast) / stream-stream join with interval + both watermarks
  → aggregate (window / session_window) or flatMapGroupsWithState(+ timeout)
  → writeStream.foreachBatch(idempotent MERGE).option("checkpointLocation", ...)
      .trigger(processingTime="30 seconds")
```
Every line of that skeleton is defensible in an interview — learn it as a unit.

### SP14 — Window aggregation on a stream
Tumbling: `window(event_ts, "1 minute")`. Sliding: `window(event_ts, "5 minutes", "1 minute")`. Session: `session_window(event_ts, "15 minutes")`.
Output mode: `append` requires a watermark (the window must be closable); `update` emits changed rows each trigger; `complete` re-emits everything (small aggregates only).

---

## 3. "Explain how X works" — three-layer template

Always answer in three layers: **definition → mechanism → practical consequence**. Layer 3 is the differentiator.

| Concept | Layer 1 | Layer 2 | Layer 3 |
|---|---|---|---|
| Shuffle | Redistributes rows so same-key rows are co-located | Map side writes partitioned files to local disk; reduce side fetches over network; stage boundary | Most expensive op → broadcast, bucket, pre-aggregate, or prune to avoid it |
| Lazy evaluation | Transformations build a plan; only actions execute | Catalyst sees the whole DAG before running | Enables predicate pushdown, column pruning, join reordering |
| AQE | Runtime re-optimisation using real shuffle stats | Coalesces small partitions, switches join strategy, splits skewed partitions | Removes most manual `shuffle.partitions` tuning, but won't fix source-data layout |
| Catalyst | The query optimiser | Unresolved → analysed → optimised logical → physical plans, cost-selected | Why DataFrames beat RDDs; why UDFs hurt (opaque to the optimiser) |
| Tungsten | Execution engine | Off-heap binary rows, cache-aware structures, whole-stage codegen | Why fewer JVM objects = less GC; why Python UDFs break codegen fusion |
| Delta log | The transaction log | Ordered JSON commits with add/remove actions + per-file stats, periodic checkpoints | Gives ACID, time travel, and file-level data skipping |
| Watermark | Bound on event lateness | Max seen event time minus threshold; state older than it is discarded | Trade-off: completeness vs state size vs append-mode latency |
| Checkpoint | Query identity + recovery state | Offsets (WAL), commits, state store | Can't be shared between queries; incompatible code changes can invalidate it |
| Exactly-once | Effective, not literal | At-least-once delivery + idempotent/transactional sink | Delta MERGE or txnAppId makes replay a no-op |

---

## 4. "Fix it" — the diagnostic ladder

```
1. Did the DATA change?  row count, bytes, file count, new key distribution
2. Did the CODE change?  git log on the job and on upstream schemas
3. WHICH stage?          Spark UI → Jobs → longest job → longest stage
4. WHAT KIND of slow?    Stage → Summary Metrics (min/median/max per task)
```

| Symptom in the UI | Diagnosis | Fix |
|---|---|---|
| max task time ≫ median | **Skew** | AQE skew join → broadcast → filter null keys → salt → split hot keys |
| huge shuffle read/write | **Shuffle volume** | broadcast small side, pre-aggregate, prune columns, bucket, filter earlier |
| "Spill (Disk)" non-zero | **Memory pressure** | more shuffle partitions, more executor memory, fix skew, avoid `collect_list` on big groups |
| thousands of tiny tasks, long listing | **Small files** | compact/`OPTIMIZE`, tune `maxPartitionBytes`, don't over-partition |
| `PythonRunner` / `BatchEvalPython` in plan | **Python UDF** | native functions → pandas UDF |
| GC time > 10% of task time | **JVM pressure** | smaller executors (~5 cores), less caching, off-heap |
| `BroadcastNestedLoopJoin` / `CartesianProduct` | **Bad join condition** | fix the join keys; a non-equi join on big data needs a rethink |
| `partitions scanned ≈ total` | **No pruning** | filter directly on the partition column, unwrapped; add Z-order/clustering |
| all tasks uniformly slow | **Resource / external** | cluster size, source DB throughput, S3 throttling, sink backpressure |
| streaming: batch duration > trigger | **Falling behind** | `maxOffsetsPerTrigger`, more partitions/consumers, lighter per-batch work |
| streaming: state rows growing forever | **Unbounded state** | watermark, `dropDuplicatesWithinWatermark`, state timeout, RocksDB |

---

## 5. Config cheat table (know what each does, don't memorise values)

| Config | Purpose | Typical guidance |
|---|---|---|
| `spark.sql.shuffle.partitions` | Post-shuffle partition count | 2–3× total cores; aim ~100–200 MB per partition; AQE mostly handles it |
| `spark.sql.adaptive.enabled` | AQE master switch | on |
| `spark.sql.adaptive.skewJoin.enabled` | Auto skew splitting | on |
| `spark.sql.autoBroadcastJoinThreshold` | Broadcast cutoff | default 10 MB; raise deliberately, `-1` disables |
| `spark.sql.files.maxPartitionBytes` | Read-side partition size | ~128 MB default |
| `spark.executor.cores` | Slots per executor | ~5 |
| `spark.executor.memory` / `memoryOverhead` | Heap / off-heap+Python | overhead ≥10–15%, more for PySpark |
| `spark.memory.fraction` / `storageFraction` | Unified memory split | 0.6 / 0.5 defaults |
| `spark.sql.sources.partitionOverwriteMode=dynamic` | Overwrite only touched partitions | essential for idempotent partition writes |
| `maxOffsetsPerTrigger` (Kafka) | Streaming backpressure | cap so batch duration < trigger |
| `spark.sql.streaming.stateStore.providerClass` | RocksDB state store | use for large state |
| `delta.autoOptimize.optimizeWrite` / `autoCompact` | Small-file prevention | on for streaming sinks |

---

## 6. Sizing math (do this on the whiteboard)

**Cluster:** 10 nodes × 16 cores × 64 GB. Reserve 1 core + 1 GB/node for the OS → 15 cores, 63 GB usable.
5 cores/executor → 3 executors/node → **30 executors**, 21 GB each → set `executor-memory 18g`, `overhead 3g`.
**Total parallelism = 30 × 5 = 150 slots.** → `shuffle.partitions ≈ 300–450`.

**Data:** 500 GB input, target 150 MB per partition → ~3,400 partitions → with 150 slots, ~23 waves of tasks. If each task is ~30 s, the stage takes ~12 minutes. Now you can reason about whether doubling the cluster is worth it.

**Sanity check to say:** "if doubling cores doesn't roughly halve the runtime, I have a serialisation point — skew, a single-threaded stage, or an external bottleneck — and adding hardware is just spending money."

---

## 7. Spark UI reading order (say this when asked "how do you debug")

Jobs → longest job → Stages → longest stage → **Summary Metrics** (the min/median/max table is where skew and spill live) → SQL tab for the plan with per-node row counts → Executors tab for GC, failed tasks, memory → Storage tab if caching.

---

## 8. Talk-track templates

**Asked to write code:**
> "I'll partition by `store_id` and order by `event_ts` descending to keep the latest record. This is a wide transformation, so there's a shuffle here — with 500 GB input I'd expect around 3,000 partitions post-shuffle. If `store_id` is skewed, this window is where it'll show up, so I'd check the task distribution."

**Asked why your approach is better:**
> "The correlated-subquery version is O(n²) because it rescans per row. The window version sorts once — O(n log n) — and does one pass. On anything above a few million rows that's the difference between minutes and hours."

**Asked about scale:**
> "At 500 GB with 150 slots, this is roughly 20 waves of tasks. The bottleneck is the shuffle at the join, so my first move is to check whether the dimension is broadcastable — that removes the shuffle for the big side entirely."

**Asked what you'd monitor:**
> "Batch duration versus trigger interval, input rate versus processing rate, state store row count, consumer lag per partition, and the DLQ rate. If processing rate falls below input rate for three consecutive batches, I'm falling behind permanently and I want a page, not a dashboard."
