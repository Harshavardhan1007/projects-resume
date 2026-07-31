# Data Modelling & Warehouse Design — Questions **With Answers**

---

## 1. Kimball vs Inmon vs Data Vault vs One Big Table.

**Kimball (dimensional, bottom-up):** build conformed dimensions and star-schema marts per business process. Fast to value, easy for analysts, denormalised for query speed. Risk: without a conformed-dimension bus matrix you get inconsistent silos.

**Inmon (top-down, CIF):** build a normalised (3NF) enterprise data warehouse first, then derive dimensional marts. More consistent and change-resilient at enterprise scale; slower to deliver, more complex.

**Data Vault 2.0:** Hubs (business keys), Links (relationships), Satellites (descriptive attributes + history). Extremely resilient to source change, fully auditable, highly parallel loading. Verbose — you always need a dimensional presentation layer on top. Popular in banking/insurance/regulated environments.

**One Big Table / wide denormalised:** with columnar engines, a single wide table per process avoids joins entirely and is very fast. Costs: storage duplication, painful attribute updates, no reusable conformed dimensions, and metric logic gets copy-pasted.

**Answer to give:** "Kimball star schema in the marts because analysts and BI tools consume it naturally and conformed dimensions keep metrics consistent; the lake's silver layer plays the role of the normalised integration layer. I'd reach for Data Vault only if the source systems churned constantly and auditability were a regulatory requirement, and for OBT only for a specific high-QPS dashboard table built *from* the star."

## 2. What is grain, and why is it the first decision?

Grain is what one row of a fact table represents — stated in a single sentence, e.g. "one row per order line item per order". Everything follows from it: which dimensions are applicable, which measures are additive, and whether a metric can be computed at all.

Declare grain **before** choosing dimensions or facts (Kimball's four-step process: pick the business process → declare the grain → identify dimensions → identify facts). The classic failure is a mixed-grain fact table (order headers and lines in one table), which silently double-counts on every aggregation.

Always model at the **lowest useful grain** — you can aggregate up, you can never disaggregate down.

## 3. Fact table types.

| Type | Grain | Behaviour | Example here |
|---|---|---|---|
| **Transaction** | One row per event | Insert-only, sparse, most common | `fct_order_line` |
| **Periodic snapshot** | One row per entity per period | Dense (rows even when nothing happened), regular | `fct_inventory_daily` |
| **Accumulating snapshot** | One row per process instance, **updated** as milestones occur | Few rows, many date columns + lag measures | `fct_shipment` |
| **Factless fact** | One row per event/condition with no measures | Measures coverage or non-events | `fct_customer_campaign_exposure` |
| **Aggregate fact** | Pre-summarised | Performance layer, must be consistent with the base fact | `agg_daily_store_product` |

Say why the accumulating snapshot matters: it's the only clean way to measure *pipeline duration* per stage (order → pick → ship → deliver) without a self-join nightmare.

## 4. Additive, semi-additive, non-additive measures.

**Additive** — sums correctly across all dimensions (revenue, quantity). **Semi-additive** — sums across some dimensions but not time (account balance, inventory on-hand: summing yesterday's and today's on-hand is meaningless; you average or take the end-of-period value). **Non-additive** — ratios and percentages (margin %, conversion rate). Store the numerator and denominator as additive facts and compute the ratio at query time; never store and sum a percentage.

## 5. Explain SCD types 0–6.

- **Type 0** — retain original; never changes (e.g. original signup date).
- **Type 1** — overwrite; no history. Cheap; use for corrections (a fixed typo shouldn't create a version).
- **Type 2** — add a new row per change with `valid_from`, `valid_to`, `is_current`, and a surrogate key. The standard for full history. Facts join to the version valid at event time.
- **Type 3** — add a "previous value" column. Only one step of history; used for a planned re-org where you want to report both ways.
- **Type 4** — move rapidly changing attributes to a separate "mini-dimension" so the main dimension doesn't explode.
- **Type 5** — Type 4 mini-dimension + a Type 1 outrigger reference from the base dimension to the *current* mini-dimension member.
- **Type 6** — hybrid 1+2+3: Type 2 rows plus a Type 1 "current value" column on every row, so you can report both "as-was" and "as-is" from a single join.

**When to choose:** Type 1 for corrections, Type 2 for anything analytically meaningful (customer segment, product price tier, store region), Type 4/5 for high-churn attributes like a credit score band, Type 6 when the business asks "show it as it was, but also as it is now".

## 6. How do you implement SCD2 correctly, and what are the failure modes?

Implementation: compute a hash over the tracked attributes; compare against the current version; if different, close the old row (`valid_to = new_effective_ts − 1 unit`, `is_current = false`) and insert the new one. In Delta this needs the two-step pattern because a single `MERGE` can't both update the matched row and insert a new row for the same key.

Failure modes to name:
- **Overlapping ranges** — from processing out-of-order effective dates. Test: no two rows for a key have intersecting `[valid_from, valid_to)`.
- **Multiple `is_current`** — from a partial rerun. Test: exactly one current row per key.
- **Gaps** — a `valid_to` that doesn't equal the next `valid_from`.
- **Type-1 changes creating Type-2 versions** — a whitespace fix generating a new version and exploding the table. Fix: hash only *tracked* attributes after normalisation.
- **Late-arriving changes** — a change with an effective date in the middle of existing history requires splitting an existing version, not appending.
- **Non-idempotent reruns** — rerunning today's load creates a duplicate version. Fix: compare hashes, so a rerun is a no-op.

## 7. Surrogate keys — why, and how do you generate them at scale?

Why: insulate the warehouse from source key changes/reuse, allow SCD2 (the same natural key needs multiple rows), support an "Unknown" member, enable compact integer joins, and let you integrate multiple source systems with colliding natural keys.

Generation options: (a) **hash surrogate key** — `md5/sha` of `(natural_key, source_system, valid_from)` — deterministic, parallel-safe, no coordination, rerun-safe; downside is 16–32 bytes vs 4–8 for an int. (b) **sequences/identity** in the warehouse — compact but requires coordination and breaks reproducibility on reruns. (c) `monotonically_increasing_id()` in Spark — **not** suitable as a stable key; it's not sequential and it changes between runs.

Modern answer: hash keys (dbt's `generate_surrogate_key`) for reproducibility in a distributed pipeline; reserve fixed values `-1 (Unknown)`, `-2 (Not Applicable)`.

## 8. Star vs snowflake schema.

Star: dimensions fully denormalised, one join from fact to dimension. Snowflake: dimensions normalised into sub-tables (product → category → department). Star wins on query simplicity and BI-tool compatibility, at the cost of some storage and update anomalies. Snowflake saves storage and makes hierarchy maintenance cleaner but adds joins.

On columnar cloud warehouses, storage is cheap and joins are the cost — so **star is the default**. Snowflake the schema pattern is not the same as Snowflake the product; make that joke once and move on.

## 9. Late-arriving facts and late-arriving dimensions — how do you handle each?

**Late-arriving fact** (event from 3 days ago arrives today): with an event-time-partitioned fact, write it into its correct event-date partition (not today's) using a MERGE or `replaceWhere`, and make downstream aggregates use a lookback window (recompute the last N days) rather than only today. Track `ingest_date` separately from `event_date` so you can measure lateness.

**Late-arriving dimension / early-arriving fact** (a fact references a customer we haven't loaded yet): options are (a) join to the `-1 Unknown` member and run a repair job when the dimension arrives; (b) create an **inferred member** — a placeholder dimension row with just the natural key and `is_inferred=true` — then update it in place (Type 1) when the real attributes arrive. Option (b) is the Kimball recommendation because the fact keeps a stable surrogate key and never needs re-keying.

**Late-arriving dimension change** (a change effective last month arrives now): you must split the existing SCD2 version and re-key any facts that fall in the affected window — this is the expensive case, so document whether your business needs it.

## 10. Conformed dimensions and the bus matrix.

A conformed dimension is one shared, identical dimension used by multiple fact tables (the same `dim_date`, `dim_product`, `dim_customer` across sales, inventory, and returns). It's what makes cross-process analysis possible ("revenue vs inventory by product per week") and what stops two teams reporting different customer counts.

The **bus matrix** is a grid of business processes (rows) × dimensions (columns) that plans which conformed dimensions each mart needs. Draw one in an interview — it instantly signals Kimball fluency. Being "conformed" means either identical, or one is a strict subset (a rolled-up conformed dimension, e.g. `dim_month` conforming to `dim_date`).

## 11. Junk, degenerate, role-playing, outrigger and mini dimensions.

- **Degenerate dimension** — a dimension key with no attributes, stored on the fact itself (`order_id`, `invoice_number`). Don't build a one-column dimension table for it.
- **Junk dimension** — collapse several low-cardinality flags/indicators (is_gift, payment_type, is_return) into one dimension of all valid combinations, instead of 6 columns on the fact.
- **Role-playing dimension** — one physical dimension used in several roles (`dim_date` as order date, ship date, delivery date). Implement as views/aliases with renamed columns.
- **Outrigger** — a dimension referenced from another dimension (a `dim_date` referenced from `dim_customer.signup_date`). Use sparingly.
- **Mini dimension** — extract fast-changing attributes (age band, credit score band) into their own dimension referenced directly from the fact, so the main dimension doesn't generate a version per change.
- **Bridge table** — resolves many-to-many (product ↔ multiple categories, account ↔ multiple customers), typically with an allocation `weight` column so measures can be allocated without double counting.

## 12. Normalisation: 1NF/2NF/3NF and why the warehouse deliberately denormalises.

1NF: atomic values, no repeating groups. 2NF: 1NF + no partial dependency on part of a composite key. 3NF: 2NF + no transitive dependency (non-key attributes depend only on the key). BCNF: every determinant is a candidate key.

OLTP normalises to eliminate update anomalies and minimise write cost — a single row update touches one place. OLAP denormalises to eliminate join cost, because the workload is read-heavy, writes are batched, and consistency is enforced by the pipeline rather than by constraints. That's the whole OLTP/OLAP contrast in one sentence — have it ready.

## 13. How would you model a slowly changing hierarchy (category tree)?

Options: (a) **fixed-depth flattening** — one column per level (`dept, category, subcategory`), simple and fast, fails if depth varies; (b) **parent-child** with a recursive CTE — flexible, slower, harder in BI tools; (c) **bridge/closure table** — one row per ancestor-descendant pair with a distance column, enabling roll-up at any level with a simple join, at the cost of maintenance; (d) **path enumeration** (`/1/17/243/`) — easy prefix queries, awkward updates.

For a warehouse serving BI, flatten to fixed depth in `dim_product` *and* maintain a closure bridge for arbitrary roll-ups. Track hierarchy changes as SCD2 on the dimension so historical reporting stays correct when a product is recategorised.

## 14. Design the layers of a modern data platform and what belongs in each.

- **Landing/raw** — immutable source-format bytes; retention and replay; no business logic. Owner: platform.
- **Bronze** — parsed, typed-as-source, append-only, lineage columns. No dedupe, no business rules.
- **Silver** — cleansed, deduped, conformed *entities*, SCD history, quarantine. This is the integration layer; it's where data engineering ends and analytics engineering begins.
- **Gold/marts** — business-facing dimensional models, aggregates, metrics. Owner: analytics engineering / domain.
- **Semantic/metric layer** — metric definitions once, consumed by every tool.
- **Serving** — BI, reverse-ETL, feature store, APIs.

Key principle: **each layer has exactly one job.** The most common real-world failure is business logic leaking into bronze, which makes replay impossible.

## 15. When would you *not* use a star schema?

- Very high-QPS application-serving queries → a denormalised/wide table or a key-value store.
- Graph-shaped questions (fraud rings, network traversal) → a graph model.
- Exploratory data science on raw events → the lake's silver layer directly.
- Extremely wide sparse event data → a nested/semi-structured columnar table with an event taxonomy.
- Real-time serving with sub-second latency → precomputed aggregates in Redis/Druid/Pinot.

## 16. How do you handle PII in a warehouse?

Classify at the source registry (`pii_columns` in your source config). Then: tokenise or hash direct identifiers at ingest; keep a separately-permissioned vault for re-identification if it's needed; apply **column-level masking** policies by role (Snowflake masking policies / Unity Catalog column masks); **row-level security** for tenant/region isolation; encrypt at rest and in transit; enforce retention and a right-to-erasure process — which is genuinely hard on an immutable lake (design for it with a deletion vector / rewrite strategy and a `subject_id → files` index); and log access for audit. Also: never let PII into logs, DLQ payloads, or error messages — an easy thing to get wrong and a great detail to mention.

## 17. Warehouse design: how would you organise databases, schemas, roles?

Separate by **environment** (dev/stage/prod) and by **layer** (`RAW`, `STAGING`, `INTERMEDIATE`, `MARTS`, `UTIL`). Functional roles (`LOADER`, `TRANSFORMER`, `REPORTER`, `ANALYST`) with grants to roles, never users; role hierarchy so `TRANSFORMER` inherits `LOADER` read access; **future grants** so new objects inherit permissions. Separate warehouses per workload for cost attribution and isolation. Naming conventions enforced in CI (`stg_`, `int_`, `dim_`, `fct_`, `agg_`). Each dev gets their own target schema so `dbt run` never collides.

## 18. Data mesh vs centralised warehouse — what's your view?

**Centralised**: one platform team owns everything. Consistent, but the team becomes a bottleneck and lacks domain knowledge. **Data mesh**: domain teams own their data as a **product** (discoverable, addressable, trustworthy, self-describing, with SLAs), on a **self-serve platform**, under **federated computational governance**.

Honest answer: mesh is an organisational solution, and it only works if domain teams actually have data engineering capacity and the platform team has built genuine self-serve tooling. In a 20-person company it's overhead. In a 2000-person company with 40 source systems it's often the only thing that scales. What survives from mesh regardless of size: **explicit data ownership, data contracts, and treating datasets as products with SLAs.**

## 19. What's a data contract and how do you enforce it?

A versioned, machine-readable agreement between a producer and consumers: schema, semantics, nullability, allowed values, freshness SLA, ownership, and a change policy. Enforcement points: (1) in the producer's CI — a schema change that breaks compatibility fails the build; (2) at the broker — Schema Registry compatibility mode; (3) at ingest — validate every payload and quarantine violations; (4) in the warehouse — dbt tests as the last line.

Say the organisational part too: contracts are only real if a breaking change has a *process* (deprecation window, consumer notification, version bump), not just a failing test.

## 20. How do you decide between batch and streaming for a given use case?

Ask: what is the **decision latency** — how quickly does someone or something act on this data? If the action is a daily replenishment order, batch. If it's blocking a fraudulent transaction, streaming. Then ask about cost (streaming is 3–10× the operational cost and complexity), correctness needs (batch reprocessing is trivially easy; streaming reprocessing needs a replayable log), and team capability (streaming means on-call).

Default to batch; justify streaming with a business latency requirement, not with novelty. Then mention **micro-batch / incremental batch every 5–15 minutes** as the underrated middle ground that satisfies most "real-time" requests at a fraction of the cost.

## 21. Design a schema for a ride-hailing / delivery business (they will ask this).

Grain-first: `fct_trip` at one row per completed trip (transaction fact); `fct_trip_status_event` at one row per status change (for funnel/duration analysis); `fct_driver_shift_daily` periodic snapshot; `fct_trip_lifecycle` accumulating snapshot with requested/accepted/arrived/started/completed timestamps and derived lags.

Dimensions: `dim_driver` (SCD2: rating band, vehicle, tier), `dim_customer` (SCD2), `dim_vehicle`, `dim_zone` (H3 hex → zone → city → country hierarchy), `dim_date`, `dim_time_of_day`, `dim_payment_type` (junk with promo/surge flags), `dim_cancellation_reason`.

Degenerate: `trip_id` on the fact. Role-playing: `dim_zone` as pickup and dropoff. Bridge: driver ↔ multiple vehicles over time. Measures: fare, surge multiplier (non-additive — store base fare and surge amount separately), distance, duration, wait time, driver payout, take rate.

Then discuss: partition by `trip_date`, cluster by `city_id, driver_id`; the surge multiplier as a non-additive measure; how to count "active drivers" (semi-additive, so define it as a distinct count over a period, not a sum).

## 22. How do you version and evolve a warehouse model without breaking consumers?

Additive changes only, by default: new columns are safe, renames and type changes are not. For breaking changes: create `v2` alongside `v1`, migrate consumers with a deprecation window, then drop. Use views as a stable public interface over physical tables so you can refactor the physical layer freely. Declare consumers explicitly (dbt `exposures`) so you know who breaks. Keep the change in CI: dbt state comparison shows exactly which downstream models a PR affects.

## 23. How do you decide what to pre-aggregate?

Look at actual query logs (Snowflake `QUERY_HISTORY`, dbt exposures) — aggregate the grain that's queried repeatedly and expensively. Rules: the aggregate must be derivable from and reconcilable with the base fact; it should be at least ~10× smaller; and it must be rebuilt by the same pipeline so it can never drift. Prefer incremental aggregates with a lookback window over full recomputes. And always keep the atomic fact — an aggregate you can't drill through is a trap.

## 24. Idempotency in loading — what does it actually require?

Four things: (1) a **deterministic key** for every row (business key or content hash); (2) a **write pattern that converges** — MERGE/upsert, or partition-scoped overwrite (`replaceWhere` / `INSERT OVERWRITE PARTITION`), never blind append; (3) **deterministic inputs** — the task reads a fixed window derived from `logical_date`, not `now()`; (4) **no side effects that repeat** — emails, API calls and alerts need their own dedupe.

Test it by running the same task three times and asserting the target table is byte-identical after each run.

## 25. What questions do you ask before designing any model?

Who consumes it and what decision do they make? What's the grain? What's the required freshness and how is that enforced? What's the retention and does anything need to be deleted (GDPR)? What history is needed — do we need "as-was" reporting? What's the expected volume in 12 months? What are the source systems' reliability and change habits? Who owns the definitions of the metrics? What happens when the data is wrong — who gets paged?

Asking these *before* drawing a schema is often what the interviewer is scoring.
