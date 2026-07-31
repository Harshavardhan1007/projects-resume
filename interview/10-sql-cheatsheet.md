# SQL Cheat Sheet — Pattern → Approach

**How to use this:** read the question, find the signal words, jump to the pattern, apply the skeleton. The logic is here; you only supply syntax and column names.

---

## 0. Query execution order (memorise — it explains half of all SQL bugs)

**Written order:** `SELECT → FROM → JOIN → WHERE → GROUP BY → HAVING → WINDOW → ORDER BY → LIMIT`

**Logical execution order:**

```
1. FROM          pick base tables
2. ON            evaluate join condition
3. JOIN          add outer rows (LEFT/RIGHT/FULL) — happens AFTER ON
4. WHERE         filter individual rows        ← no aliases, no aggregates, no window fns
5. GROUP BY      collapse into groups
6. HAVING        filter groups                 ← aggregates allowed, window fns NOT
7. SELECT        compute expressions, aliases created here
8. WINDOW fns    evaluated here (after HAVING, before ORDER BY/DISTINCT)
9. DISTINCT      dedupe result rows
10. ORDER BY     sort                          ← aliases ARE available
11. LIMIT/OFFSET truncate
```

**Consequences you will be asked about:**

| Question | Answer |
|---|---|
| Why can't I use a `SELECT` alias in `WHERE`? | `WHERE` (step 4) runs before `SELECT` (step 7). Use a CTE/subquery, or repeat the expression. |
| Why *can* I use an alias in `ORDER BY`? | `ORDER BY` (step 10) runs after `SELECT`. |
| Why can't I filter on `ROW_NUMBER()` in `WHERE`? | Window functions run at step 8, after `WHERE`. Wrap in a CTE, or use `QUALIFY` (Snowflake/BigQuery/Databricks). |
| Why did my `LEFT JOIN` behave like an `INNER JOIN`? | You put a condition on the right table in `WHERE` (step 4, after nulls were added) instead of in `ON` (step 2). **Filter the right table in `ON`, filter the left table in `WHERE`.** |
| `WHERE` vs `HAVING`? | `WHERE` filters rows before grouping (cheaper — always prefer it); `HAVING` filters after, on aggregates. |
| Why is `COUNT(*)` different from `COUNT(col)`? | `COUNT(*)` counts rows; `COUNT(col)` skips nulls. `COUNT(DISTINCT col)` skips nulls too. |

---

## 1. The decision tree — pick your weapon in 5 seconds

```
Does the question say "per / for each / within each group"?
   └─ YES → window function with PARTITION BY   (90% of the time)
Does it compare a row to another row of the SAME table?
   ├─ previous/next row        → LAG / LEAD
   ├─ running/cumulative       → SUM() OVER (ORDER BY ...)
   ├─ ranking / top-N          → ROW_NUMBER / RANK / DENSE_RANK
   └─ arbitrary pairs          → self-join
Does it ask for rows that DON'T exist / are missing?
   └─ LEFT JOIN ... IS NULL  or  NOT EXISTS  (never NOT IN with nullable columns)
Does it ask for "all of" / "every"?
   └─ relational division: COUNT(DISTINCT x) = (SELECT COUNT(*) FROM ...)
Does it involve consecutive / streaks / gaps / sessions?
   └─ gaps-and-islands: row_number difference, or lag-based flag + cumulative sum
Does it need a row per day/hour even when nothing happened?
   └─ date spine (generated calendar) LEFT JOIN facts
Does it involve time ranges / validity / overlap?
   └─ BETWEEN valid_from AND valid_to, or interval overlap condition
Is it "reshape columns↔rows"?
   └─ conditional aggregation (pivot) / UNION ALL or UNPIVOT (unpivot)
Is it hierarchical / parent-child?
   └─ recursive CTE
Otherwise → plain GROUP BY
```

---

## 2. Window function reference

| Family | Functions | Notes |
|---|---|---|
| **Ranking** | `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE(n)`, `PERCENT_RANK`, `CUME_DIST` | Ties: `ROW_NUMBER` = arbitrary unique (1,2,3), `RANK` = skips (1,1,3), `DENSE_RANK` = no skip (1,1,2) |
| **Offset** | `LAG(col, n, default)`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` | `LAST_VALUE` needs an explicit frame (`ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`) or it returns the current row — classic trap |
| **Aggregate** | `SUM/AVG/COUNT/MIN/MAX ... OVER (...)` | With `ORDER BY` → running; without `ORDER BY` → whole-partition total |

**Frames:**

| Clause | Meaning |
|---|---|
| `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` | Physical: previous 6 rows. Use for "last N rows". |
| `RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW` | Logical: by value of the ORDER BY column. Use for "last 7 calendar days" when days may be missing. |
| `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` | Default when `ORDER BY` is present → running total |
| `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` | Whole partition |

**Trap:** default frame with `ORDER BY` is `RANGE UNBOUNDED PRECEDING`, which with duplicate ORDER BY values includes **all peers** — so a running total over a date with 5 rows jumps by all 5 at once. If you want strict row-by-row, say `ROWS` explicitly.

---

## 3. Join chooser

| Need | Join |
|---|---|
| Only matching rows | `INNER` |
| All left rows + matches | `LEFT` |
| Rows in A **not** in B | `LEFT JOIN ... WHERE b.key IS NULL` or `NOT EXISTS` |
| Existence check only (no columns needed, no fan-out) | `WHERE EXISTS` / `LEFT SEMI JOIN` |
| Non-existence check | `WHERE NOT EXISTS` / `LEFT ANTI JOIN` |
| All combinations | `CROSS JOIN` (date spine × entity grid) |
| Match on a range, not equality | `JOIN ... ON f.ts BETWEEN d.valid_from AND d.valid_to` |
| Row-by-row correlated subquery per row | `LATERAL` / `CROSS APPLY` (top-1 per row) |

**`NOT IN` warning:** if the subquery returns a single `NULL`, `NOT IN` returns **no rows at all** (because `x <> NULL` is UNKNOWN). Always use `NOT EXISTS` or add `WHERE col IS NOT NULL`. This is a top-5 interview gotcha.

**Fan-out rule:** joining a 1:N table multiplies rows and inflates every `SUM`. If you must join header + lines + shipments, aggregate each to the common grain **first** in separate CTEs, then join. Symptom: someone adds `DISTINCT` to "fix" wrong numbers — that's a fan-out bug, not a dedupe problem.

---

## 4. Pattern library

### P1 — Nth highest / second highest (the classic)

**Signal:** "second highest", "top 3", "Nth largest".

**Three approaches, and what each says about you:**

| Approach | Skeleton | When |
|---|---|---|
| **Window (best)** | `DENSE_RANK() OVER (ORDER BY salary DESC) = 2` in a CTE, then filter | Default answer. Handles ties correctly, one pass. |
| `LIMIT/OFFSET` on distinct | `SELECT DISTINCT salary ORDER BY salary DESC LIMIT 1 OFFSET 1` | Simple, works only for one global value, returns nothing if fewer than N |
| Correlated subquery | `WHERE (SELECT COUNT(DISTINCT s2.salary) FROM t s2 WHERE s2.salary > s.salary) = 1` | Show you *can* do it, then say it's O(n²) and you'd never ship it |

**Per group:** `DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC)`.

**What the interviewer probes next — have answers ready:**
1. *"What if there are ties?"* → `DENSE_RANK` returns all tied employees at rank 2; `ROW_NUMBER` returns exactly one arbitrarily; `RANK` skips ranks so there may be no rank 2 at all. Ask which they want.
2. *"What if a department has only one employee?"* → returns nothing for that department. If they want a NULL row, `LEFT JOIN` from the department list.
3. *"How does this execute?"* → scan the table, partition/sort by (dept, salary desc) — that's the expensive step — assign ranks in one pass over the sorted data, then filter. Cost is dominated by the sort: O(n log n). On a big table, a composite index/clustering on `(dept_id, salary DESC)` lets the engine read in order and skip the sort.
4. *"Which is faster, `DENSE_RANK` or the correlated subquery?"* → window, decisively: one sort vs one scan per row.

### P2 — Top N per group

**Signal:** "top 3 products per category", "most recent order per customer", "best X in each Y".

**Skeleton:** `ROW_NUMBER() OVER (PARTITION BY grp ORDER BY metric DESC)` in a CTE → `WHERE rn <= N`. Use `QUALIFY rn <= N` where supported (Snowflake/BigQuery/Databricks) — one less CTE and a nice flex.

Choose the ranking function by tie rule: exactly N rows → `ROW_NUMBER` (add a deterministic tiebreaker column so results are reproducible); include all ties → `RANK`/`DENSE_RANK`.

**Alternative for N=1 only:** correlated `MAX` or `DISTINCT ON` (Postgres) or `LATERAL ... LIMIT 1`.

### P3 — Deduplication

**Signal:** "remove duplicates", "keep the latest record", "the source sends the same row twice".

**Skeleton:**
```
ROW_NUMBER() OVER (PARTITION BY <natural key> ORDER BY <event_ts> DESC, <ingest_ts> DESC) = 1
```
Always **two-level ordering** — event time first, then a technical tiebreaker (ingest time, offset, file name) so the result is deterministic. Non-deterministic dedupe is a real production bug and mentioning it scores points.

**Variants:** exact-duplicate rows → `SELECT DISTINCT` or `GROUP BY` all columns. Find the duplicates (don't remove) → `GROUP BY key HAVING COUNT(*) > 1`. Show what differs between duplicates → self-join on key and compare columns.

### P4 — Running total / cumulative

**Signal:** "running", "cumulative", "to date", "balance over time".

`SUM(x) OVER (PARTITION BY grp ORDER BY dt ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`

Say `ROWS` explicitly (see the peer-rows trap above). For a cumulative count of distinct entities, window functions can't do it — use a "first seen date" CTE (`MIN(dt) per entity`) then a running count of first-seen events. That trick is worth memorising; it comes up as "cumulative unique users".

### P5 — Moving average / rolling window

**Signal:** "7-day average", "rolling 30 days", "trailing".

Row-based: `AVG(x) OVER (ORDER BY dt ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)` — **only correct if every day has a row.**
Date-based: `RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW` — correct with gaps.
Safest general answer: **build a date spine first**, then use `ROWS`. Volunteering this distinction is a strong signal.

### P6 — Period-over-period (MoM, YoY, WoW)

**Signal:** "growth", "compared to last month", "% change".

Aggregate to the period grain in a CTE, then `LAG(metric, 1) OVER (PARTITION BY grp ORDER BY period)`.
- MoM: `LAG(...,1)` over monthly grain.
- YoY on monthly data: `LAG(...,12)` — **but only if there are no missing months**; otherwise self-join on `month = other.month - 12`.
- Growth %: `(cur - prev) / NULLIF(prev, 0)` — always `NULLIF` to avoid divide-by-zero.

### P7 — Gaps and islands (consecutive runs)

**Signal:** "consecutive", "streak", "in a row", "uninterrupted", "continuous period".

**The trick:** for consecutive integers/dates, `value − ROW_NUMBER()` is **constant within a run**. Group by that constant.

```
step 1: rn = ROW_NUMBER() OVER (PARTITION BY user ORDER BY dt)
step 2: grp = dt - rn * INTERVAL '1 day'      -- constant per streak
step 3: GROUP BY user, grp → COUNT(*) = streak length, MIN(dt)/MAX(dt) = bounds
```

**Variant — value-change islands** (collapse consecutive identical statuses):
```
step 1: flag = CASE WHEN status <> LAG(status) OVER (PARTITION BY id ORDER BY ts) THEN 1 ELSE 0 END
step 2: grp  = SUM(flag) OVER (PARTITION BY id ORDER BY ts)
step 3: GROUP BY id, grp, status → MIN(ts), MAX(ts)
```

Memorise both. Between them they solve streaks, sessions, status ranges, downtime windows, and "longest period without X".

### P8 — Sessionisation

**Signal:** "session", "30-minute gap", "visit".

Exactly the value-change island pattern with a time-gap flag:
```
gap_flag = CASE WHEN event_ts - LAG(event_ts) OVER (PARTITION BY user ORDER BY event_ts)
                     > INTERVAL '30 minutes'
              OR LAG(event_ts) OVER (...) IS NULL
           THEN 1 ELSE 0 END
session_id = SUM(gap_flag) OVER (PARTITION BY user ORDER BY event_ts)
```
Then aggregate per `(user, session_id)`. Mention the boundary problem: a session spanning midnight or a batch boundary needs a lookback window in an incremental pipeline.

### P9 — Cohort retention

**Signal:** "cohort", "retention", "% still active in month N".

```
CTE 1: cohort      = MIN(first_active_month) per user
CTE 2: activity    = distinct (user, active_month)
CTE 3: join → period_number = months_between(active_month, cohort_month)
final: COUNT(DISTINCT user) per (cohort_month, period_number)
       / cohort size  → pivot period_number into columns
```
Denominator = the cohort's size at period 0. Say that explicitly — getting the denominator wrong is the usual mistake.

### P10 — Funnel / conversion

**Signal:** "funnel", "drop-off", "conversion rate", "% who reached step N".

Conditional aggregation, one pass:
```
COUNT(DISTINCT CASE WHEN event='view'     THEN user END) AS viewed,
COUNT(DISTINCT CASE WHEN event='cart'     THEN user END) AS carted, ...
```
If steps must be **ordered in time**, first compute per user the `MIN(ts)` of each step, then require `cart_ts > view_ts`. Asking "does the order matter?" is the clarifying question they want.

### P11 — Missing rows / date spine

**Signal:** "including days with zero", "for every day", "even if there were no sales".

Generate a calendar (`generate_series` / `GENERATOR` / a `dim_date` table), `CROSS JOIN` it to the entity list to build the full grid, then `LEFT JOIN` the facts and `COALESCE(metric, 0)`.

Always needed before: moving averages with `ROWS`, LOCF fill-forward, stockout detection (a missing row is not a zero), and any chart that must not lie.

### P12 — Fill forward (LOCF)

**Signal:** "carry the last known value", "last non-null".

```
grp = COUNT(value) OVER (PARTITION BY key ORDER BY dt ROWS UNBOUNDED PRECEDING)
filled = FIRST_VALUE(value) OVER (PARTITION BY key, grp ORDER BY dt)
```
The trick is that `COUNT` of a nullable column increments only on non-nulls, so it labels each "run" that starts with a real value.

### P13 — Relational division ("all of", "every")

**Signal:** "customers who bought **every** product in category X", "users active on **all** platforms".

```
GROUP BY customer
HAVING COUNT(DISTINCT product_id) = (SELECT COUNT(*) FROM required_products)
```
(after filtering the fact to the required set). The `NOT EXISTS (… NOT EXISTS …)` double-negative version exists — mention you know it, then use the counting version because it's readable.

### P14 — Point-in-time / SCD2 join

**Signal:** "the price at the time of the order", "the customer's segment when they purchased", "as-was".

```
JOIN dim d ON f.customer_id = d.customer_id
          AND f.event_ts >= d.valid_from
          AND f.event_ts <  d.valid_to
```
Half-open interval `[from, to)` — avoids double-matching at boundaries. Use `'9999-12-31'` rather than `NULL` for the open end so the `BETWEEN` doesn't drop current rows. If the dimension might be missing, `LEFT JOIN` and `COALESCE(d.sk, -1)`.

### P15 — Interval overlap / merge

**Overlap test:** two ranges overlap iff `a.start < b.end AND b.start < a.end`. Memorise this; deriving it live wastes two minutes.

**Merge overlapping ranges:** sort by start; `running_max_end = MAX(end) OVER (ORDER BY start ROWS UNBOUNDED PRECEDING)`; a new island starts when `start > LAG(running_max_end)`; then the island pattern (P7) collapses them.

### P16 — Pivot / unpivot

**Pivot (rows→columns):** conditional aggregation — `SUM(CASE WHEN month='Jan' THEN amt END) AS jan`. Works everywhere; the native `PIVOT` clause is nicer but engine-specific and requires known column values. For dynamic columns you need dynamic SQL — say that, don't attempt it live.

**Unpivot (columns→rows):** `UNION ALL` of one `SELECT` per column, or the native `UNPIVOT`, or `LATERAL/CROSS JOIN` over a values list.

### P17 — Hierarchies (recursive CTE)

**Signal:** "org chart", "manager chain", "category tree", "bill of materials", "all descendants".

```
WITH RECURSIVE t AS (
  SELECT id, parent_id, 1 AS lvl, CAST(name AS VARCHAR) AS path   -- anchor
  FROM nodes WHERE parent_id IS NULL
  UNION ALL
  SELECT n.id, n.parent_id, t.lvl+1, t.path || '>' || n.name      -- recursive
  FROM nodes n JOIN t ON n.parent_id = t.id
) SELECT * FROM t
```
Always mention a **depth guard** (`WHERE lvl < 50`) — a cycle in the data makes this run forever, and knowing that is the senior signal. Alternative for read-heavy workloads: a **closure/bridge table** with all ancestor-descendant pairs.

### P18 — Median and percentiles

Native: `PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY x)` (interpolated) or `PERCENTILE_DISC` (actual value present in the data).
Without it: rank both ascending and descending and take rows where `asc_rank` and `desc_rank` are within one of each other, then average — handles even and odd counts.
At scale: `APPROX_PERCENTILE` / t-digest; say you'd use it on billions of rows and explain the accuracy trade-off.

### P19 — Ratio to total / share

`x / SUM(x) OVER (PARTITION BY grp)` — one pass, no self-join. Wrap the denominator in `NULLIF(..., 0)`.
For "top N products that make up 80% of revenue" (Pareto): running total over ordered revenue ÷ grand total, then filter `<= 0.8`.

### P20 — Bucketing / histogram

`WIDTH_BUCKET`, `NTILE(n)`, or a `CASE` ladder. For equal-count buckets use `NTILE`; for equal-width use arithmetic on the value. Always `LEFT JOIN` from a bucket-definition list so empty buckets still appear.

### P21 — First / last per group without a full sort

`FIRST_VALUE(x) OVER (PARTITION BY g ORDER BY ts)` with an explicit frame, or `MIN(ts)` + self-join, or `ROW_NUMBER = 1`. On huge data, `MIN/MAX` with `GROUP BY` beats a window when you only need the timestamp, not the whole row.

### P22 — Self-join for pairs

**Signal:** "products bought together", "pairs of users in the same city", "employees earning more than their manager".

```
FROM t a JOIN t b ON a.order_id = b.order_id AND a.product_id < b.product_id
```
The `<` (not `<>`) gives each unordered pair once and removes self-pairs. Mention the O(n²) risk on high-cardinality groups and that you'd cap group size or pre-filter.

### P23 — Data quality checks (they love these)

| Check | Query shape |
|---|---|
| Duplicate PK | `GROUP BY pk HAVING COUNT(*) > 1` |
| Orphan FK | `LEFT JOIN dim ... WHERE dim.key IS NULL` |
| Volume anomaly | today's count vs `PERCENTILE_CONT(0.5)` of the trailing 7 days |
| Null-rate drift | `AVG(CASE WHEN col IS NULL THEN 1 ELSE 0 END)` per day, compared with `LAG` |
| Freshness | `MAX(loaded_at)` vs `CURRENT_TIMESTAMP` against a per-table SLA |
| Impossible sequence | `WHERE delivered_ts < shipped_ts` |
| Frozen column | `COUNT(DISTINCT col)` per day dropping to 1 |
| SCD2 integrity | overlapping ranges via self-join on the overlap test; `COUNT(*) FILTER (WHERE is_current) > 1` per key |
| Reconciliation | `SUM` in source vs `SUM` in target for the same window, with the variance |

### P24 — Building SCD Type 2 from snapshots

```
1. hash tracked attributes per key per snapshot date
2. flag change: hash <> LAG(hash) OVER (PARTITION BY key ORDER BY snapshot_dt) OR LAG IS NULL
3. keep only changed rows → these are the versions
4. valid_from = snapshot_dt
   valid_to   = LEAD(snapshot_dt) OVER (PARTITION BY key ORDER BY snapshot_dt)  -- coalesce to '9999-12-31'
   is_current = valid_to = '9999-12-31'
```
Steps 2 and 4 (`LAG` to detect change, `LEAD` to close the interval) are the whole pattern.

### P25 — Attribution (first-touch / last-touch)

Per conversion, look back at that user's touchpoints before the conversion timestamp: `ROW_NUMBER() OVER (PARTITION BY conversion_id ORDER BY touch_ts ASC)` = 1 for first-touch, `DESC` = 1 for last-touch. Linear/positional attribution = assign `1/COUNT(*)` weight per touch. Mention the lookback window (30 days is typical) — models without one are wrong.

---

## 5. Traps checklist — run this before you say "done"

- [ ] `NOT IN` with a nullable subquery → returns nothing. Use `NOT EXISTS`.
- [ ] Condition on the right table in `WHERE` turned my `LEFT JOIN` into an `INNER JOIN`.
- [ ] Join fan-out inflating `SUM` — did I aggregate to a common grain first?
- [ ] `COUNT(col)` silently skipping nulls when I meant `COUNT(*)`.
- [ ] `AVG` ignoring nulls when the business wants them treated as 0.
- [ ] Divide by zero → wrap the denominator in `NULLIF(x, 0)`.
- [ ] Ties: did I confirm `ROW_NUMBER` vs `RANK` vs `DENSE_RANK`?
- [ ] Non-deterministic ordering — did I add a tiebreaker column?
- [ ] Default window frame including peer rows when I wanted strict rows.
- [ ] `LAST_VALUE` without an explicit frame returning the current row.
- [ ] `BETWEEN` on timestamps including the upper boundary (use `>= start AND < end`).
- [ ] Timezone: is `event_ts` UTC and the report in local time?
- [ ] String comparison case/whitespace sensitivity.
- [ ] `DISTINCT` used to paper over a join bug.
- [ ] Missing dates making a rolling average wrong.
- [ ] Filtering on a partition column wrapped in a function (`date_trunc(...) = ...`) → kills pruning. Filter with a range instead.

---

## 6. The optimisation talk track (for "how would you make this faster?")

Say these in order — it reads as a checklist a professional actually runs:

1. **Reduce rows early** — push filters as close to the scan as possible; filter before the join, not after.
2. **Reduce columns** — no `SELECT *`; columnar engines charge by column read.
3. **Enable pruning** — filter directly on the partition/clustering column, unwrapped, so the engine can skip files/micro-partitions.
4. **Fix the join** — is the small side broadcastable? Are the keys unique (fan-out)? Is it an equi-join?
5. **One pass instead of many** — replace repeated subqueries over the same table with conditional aggregation or a single window pass.
6. **Replace correlated subqueries** with joins or window functions (O(n²) → O(n log n)).
7. **Pre-aggregate** — if this runs daily on the same grain, materialise it incrementally instead of recomputing.
8. **Physical layout** — index (OLTP), clustering key / sort key / Z-order (warehouse and lake), partitioning by the time column.
9. **Then, and only then**, more compute — and note that if doubling the warehouse doesn't halve the runtime, the bottleneck is elsewhere.

---

## 7. Engine differences worth naming

| Feature | Postgres | Snowflake | Spark SQL | BigQuery |
|---|---|---|---|---|
| Filter on window result | subquery/CTE | `QUALIFY` | subquery/CTE | `QUALIFY` |
| Top-1 per group shortcut | `DISTINCT ON` | `QUALIFY ROW_NUMBER()=1` | `ROW_NUMBER` in CTE | `QUALIFY` |
| Date series | `generate_series` | `GENERATOR` + `SEQ4()` | `sequence()` + `explode` | `GENERATE_DATE_ARRAY` |
| Semi-structured | `jsonb` operators | `VARIANT` + `LATERAL FLATTEN` | `from_json`, `explode`, `get_json_object` | `JSON` type, `UNNEST` |
| Upsert | `INSERT ... ON CONFLICT` | `MERGE` | `MERGE INTO` (Delta) | `MERGE` |
| Approx distinct | `HLL` extension | `APPROX_COUNT_DISTINCT` | `approx_count_distinct` | `APPROX_COUNT_DISTINCT` |
| String agg | `STRING_AGG` | `LISTAGG` | `collect_list`/`concat_ws` | `STRING_AGG` |

Ask "which SQL dialect should I write in?" at the start. It takes three seconds and prevents a whole class of "that doesn't exist here" corrections.
