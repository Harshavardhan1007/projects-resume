# Python, PySpark & Spark SQL Coding Questions (Questions Only)

**No answers by design.** Write and run every one. For PySpark questions, also inspect the physical plan (`.explain(True)`) and the Spark UI — the interviewer will ask what happened under the hood.

---

## Part A — Core Python (data engineering flavour)

### A1. Data structures & idioms
1. Given a list of dicts (records), group them by a key without `pandas`. Then do it with `itertools.groupby` and explain the sorting requirement.
2. Flatten an arbitrarily nested dictionary into dotted-path keys. Then reverse the operation.
3. Flatten an arbitrarily nested list of lists, iteratively (no recursion) and recursively.
4. Merge two dictionaries where values are lists, concatenating on key collision. Do it three ways.
5. Find the top K frequent elements in a large list — compare `Counter.most_common`, a heap, and sorting; give complexities.
6. Deduplicate a list of dicts on a subset of keys, preserving first-seen order.
7. Implement an LRU cache from scratch, then show the stdlib equivalent.
8. Given two large lists of IDs, find items in A not in B efficiently; explain why set difference beats a nested loop and what the memory cost is.
9. Chunk an iterable into batches of size N without loading everything into memory.
10. Given a list of (start, end) intervals, merge the overlapping ones.
11. Implement a function that returns a rolling window average over a stream of numbers using a deque.
12. Write a function that safely gets a deeply nested value from JSON with a default, without try/except chains.
13. Given a CSV with inconsistent column ordering across files, write a reader that normalises to a canonical schema.
14. Implement a case-insensitive, whitespace-tolerant column-name normaliser (snake_case) and handle collisions.
15. Sort a list of records by multiple keys with mixed ascending/descending order.

### A2. Generators, iterators, memory
16. Read a 50 GB JSONL file and compute per-key aggregates using constant memory.
17. Write a generator pipeline (read → parse → filter → transform → batch) and explain laziness.
18. What's the memory difference between a list comprehension and a generator expression? Demonstrate with `sys.getsizeof` and a real file.
19. Implement `itertools.islice`-like behaviour manually.
20. Write a generator that yields records from multiple files as one continuous stream, tracking provenance.
21. Implement a resumable file reader that can restart from a byte offset after a crash.
22. Stream-decompress a gzipped file and parse it line by line without writing to disk.

### A3. Functions, decorators, context managers, OOP
23. Write a `@retry` decorator with exponential backoff, jitter, a max attempt count, and selective exception types.
24. Write a `@timed` decorator that logs execution time and pushes a metric.
25. Write a context manager that opens a DB connection, commits on success, rolls back on exception, always closes. Do it with a class and with `@contextmanager`.
26. Write a context manager that writes to a temp file and atomically renames on success (atomic write pattern).
27. Explain and demonstrate the mutable default argument bug.
28. Explain `*args`, `**kwargs`, positional-only and keyword-only parameters; write a function using all of them.
29. Implement an abstract base class `SourceReader` with concrete `JdbcReader`, `RestReader`, `SftpReader` subclasses — this is your ingestion engine design.
30. Explain `__slots__` and when it matters for a data pipeline.
31. Difference between `@staticmethod`, `@classmethod`, instance methods — give a pipeline example of each.
32. Write a dataclass (or Pydantic model) for a source config with validation, defaults, and type coercion.
33. Implement `__enter__`/`__exit__` on a Spark session wrapper that stops the session cleanly.
34. Explain shallow vs deep copy with a nested config dict that got mutated across pipeline runs.

### A4. Errors, logging, testing
35. Design an exception hierarchy for a data pipeline (`PipelineError` → `SourceError`, `SchemaError`, `QualityError`) and explain why.
36. Write structured JSON logging with correlation/run IDs propagated through the pipeline.
37. Write `pytest` fixtures for a Spark session (session-scoped) and a temp lake directory (function-scoped).
38. Write a parametrised test covering 8 edge cases of a date parser handling 5 input formats.
39. Mock an external REST API in a test without hitting the network.
40. Write a test asserting two Spark DataFrames are equal ignoring row order and column order.
41. How would you test a function that writes to S3? Write it.

### A5. Concurrency & performance
42. Fetch 500 API endpoints concurrently — implement with `ThreadPoolExecutor` and with `asyncio`; explain which is right here and why.
43. Explain the GIL and give one pipeline task where multiprocessing helps and one where threading helps.
44. Implement a rate limiter (token bucket) for an API with 100 req/min.
45. Implement a producer/consumer with `queue.Queue` and bounded backpressure.
46. Profile a slow function with `cProfile` and describe how you'd read the output.
47. Given a function that processes 10M records in a Python loop, list four ways to speed it up in order of effort/benefit.

### A6. Files, formats, APIs
48. Parse a fixed-width file given a positions map from config; handle padding, sign overpunch, and short lines.
49. Parse a CSV with embedded commas, quoted newlines, a BOM, and mixed encodings.
50. Parse an XML file with nested repeating elements into flat records.
51. Read an Excel workbook with multiple sheets and merged cells into tidy records.
52. Extract text and tables from a PDF invoice and map them to a structured record; handle a scanned page.
53. Write and read Parquet with `pyarrow`, controlling compression, row group size, and dictionary encoding.
54. Convert between Avro, Parquet and JSON preserving types (especially decimals and timestamps).
55. Write a paginated API client handling cursor pagination, 429 rate limits with `Retry-After`, and partial failures.
56. Implement incremental API extraction with a persisted watermark that's safe to resume mid-run.
57. Compute a stable hash of a record for dedupe — which fields, which algorithm, and how do you handle nulls and float precision?
58. Write a file-arrival watcher that only processes complete files (how do you know a file is complete?).

---

## Part B — PySpark

### B1. DataFrame API basics
59. Read a CSV with an explicit schema; then show what changes with `inferSchema=True` and why you'd avoid it.
60. Read JSON with `PERMISSIVE` mode and capture `_corrupt_record`; route bad rows to a quarantine path.
61. Given a nested JSON with arrays of structs, explode to one row per array element and flatten all struct fields dynamically.
62. Convert a struct column to a map and back; extract all keys from a map column.
63. Given a DataFrame with 200 columns, select all columns except 5, and rename all columns to snake_case programmatically.
64. Pivot a long DataFrame to wide and back (`pivot`, `stack`).
65. Handle nulls: `fillna` per-type, `coalesce`, `nullif`-equivalent, and dropping rows by null threshold.
66. Parse a timestamp column with 4 different formats present in the same column.
67. Convert timestamps between UTC and a per-row timezone column.
68. Add a monotonically increasing ID — explain why `monotonically_increasing_id()` is not a sequential key and what to use instead for surrogate keys.
69. Write a DataFrame partitioned by date, ensuring roughly 256 MB files.
70. Implement `dropDuplicates` semantics but keeping the latest row per key by event time.

### B2. Joins, aggregations, windows
71. Broadcast join a small dimension explicitly; verify the plan changed.
72. Implement a salted join to fix skew where one key holds 40% of rows.
73. Perform a range join (fact event time between dimension `valid_from` and `valid_to`) efficiently.
74. Implement a left anti join and a left semi join; state when each is appropriate.
75. Compute top N per group with a window and with `groupBy` + `collect_list` + array sort — compare plans.
76. Compute a 7-day rolling sum per key using window frames on a timestamp (`rangeBetween` with seconds).
77. Compute session IDs with `lag` + cumulative sum.
78. Compute a running total per key with correct partitioning, and explain why a window without `partitionBy` is dangerous.
79. Aggregate with multiple grain levels in one pass using `grouping_sets` in Spark SQL.
80. Implement `first_value`/`last_value` ignoring nulls and explain the frame default gotcha.

### B3. UDFs and performance
81. Write a Python UDF, then rewrite it as a pandas (Arrow) UDF, then rewrite it with native Spark functions. Benchmark all three on 50M rows.
82. Write a pandas UDF of each type: series-to-series, iterator-of-series, and grouped map (`applyInPandas`).
83. Use `mapInPandas` to run a batched ML model over a large DataFrame.
84. Explain and demonstrate why `df.collect()` on a large DataFrame kills the driver; write the safe alternative.
85. Show the difference between `cache()`, `persist(StorageLevel...)`, and `checkpoint()` with a concrete reuse scenario.
86. Repartition vs coalesce: demonstrate the shuffle difference and the small-file consequence.
87. Write a job that reads 100k small files efficiently; what settings and what strategy?
88. Given a job with 15 stages, explain how you'd identify which stage to optimise from the Spark UI.

### B4. Delta Lake
89. Write an idempotent upsert with `MERGE INTO` keyed on a business key.
90. Implement SCD Type 2 with Delta MERGE (handle the "close old + insert new" problem).
91. Implement a partition-scoped `replaceWhere` overwrite for a daily reload.
92. Read a Delta table as of a version and as of a timestamp; describe a real recovery scenario using it.
93. Enable Change Data Feed and build an incremental downstream consumer from it.
94. Run `OPTIMIZE` with `ZORDER BY` and measure files scanned before and after.
95. Demonstrate schema evolution: additive column with `mergeSchema`, and what happens with an incompatible type change.
96. Write a `VACUUM` policy and explain the risk of setting retention too low.
97. Show how Delta gives ACID: describe what's in `_delta_log` after two concurrent writers, and what conflict resolution occurs.

### B5. Structured Streaming
98. Read from Kafka, deserialize Avro with Schema Registry, and write to Delta with checkpointing.
99. Add a watermark and deduplicate on `event_id` within the watermark; explain state growth without it.
100. Implement a stream–static join to a Delta dimension and explain the refresh behaviour.
101. Implement a stream–stream left outer join with watermarks on both sides and a time-range condition; explain why both are mandatory.
102. Implement tumbling, sliding, and session windows over event time.
103. Implement `flatMapGroupsWithState` for a per-key state machine with an event-time timeout.
104. Use `foreachBatch` to write to two sinks idempotently in one micro-batch.
105. Write a query that routes deserialisation failures to a DLQ without failing the stream.
106. Demonstrate recovery: kill the query mid-batch, restart, and prove no duplicates and no loss in the sink.
107. Configure and explain `maxOffsetsPerTrigger`, `startingOffsets`, `failOnDataLoss`, and trigger modes.
108. Emit custom metrics from a `StreamingQueryListener`.

### B6. Spark SQL specifics
109. Register a DataFrame as a temp view and write the equivalent of your DataFrame logic in Spark SQL; compare plans.
110. Write a Spark SQL query using `QUALIFY`-equivalent logic (Spark has no `QUALIFY` — how do you express it?).
111. Use `higher-order functions` (`transform`, `filter`, `aggregate`, `exists`) on array columns instead of exploding.
112. Write a query using `LATERAL VIEW EXPLODE` and its `OUTER` variant; when does the difference matter?
113. Create a bucketed table and demonstrate a shuffle-free join between two bucketed tables.
114. Use `hints` (`BROADCAST`, `MERGE`, `SHUFFLE_HASH`, `SHUFFLE_REPLICATE_NL`) and observe the plan change.
115. Write a CTE-heavy query and explain whether Spark materialises CTEs.
116. Use `ANALYZE TABLE ... COMPUTE STATISTICS` and show how CBO changes the join order.

---

## Part C — Mixed / take-home style

117. Build a config-driven ingestion function: given a YAML source spec, return a DataFrame. Support jdbc/csv/json/parquet/avro, incremental watermarking, and schema enforcement.
118. Write a generic data quality runner: given a list of rule definitions, apply them to a DataFrame and return `(passed_df, quarantined_df, results_df)`.
119. Write a reusable SCD2 function that works for any dimension given a key, tracked columns, and an effective timestamp column.
120. Write a reconciliation function comparing a source table and a target table on counts, sums, and row-level hashes, returning the differences.
121. Write a backfill runner that processes a date range in chunks with bounded concurrency, idempotently, and resumes from the last successful chunk.
122. Write a small framework that emits pipeline run metadata (run id, source, rows in/out, quarantined, duration, status) to an ops table.
123. Implement a schema registry check: compare an incoming DataFrame's schema to a stored contract and classify the diff as compatible/breaking.
124. Given 10 years of daily partitions with wrong data for a 3-month window, write the repair job — safely, idempotently, without a full table rewrite.
125. Implement partition pruning verification: assert that a given query reads only the expected partitions (fail the test if not).

---

## How to practise

- Solve on **your own project data**, not toy DataFrames. Interviewers ask "what did the plan look like".
- For every PySpark answer, be able to state: how many stages, where the shuffle is, what the join strategy is, and what you'd tune.
- Time-box: SQL 10 min, Python 15 min, PySpark 20 min. If you exceed it, that's the question to redo tomorrow.
- Keep a `mistakes.md`. Re-solve everything in it weekly.
