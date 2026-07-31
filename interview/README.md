# Data Engineering Interview Guide — 14 LPA+ / Product Companies

Target roles: Data Engineer II / Senior Data Engineer / Big Data Engineer at Amazon, Google, Microsoft, Meta, Uber, Swiggy, Zomato, Flipkart, PhonePe, Razorpay, Walmart Labs, Salesforce, Atlassian, ThoughtSpot, Rubrik, Media.net, Sprinklr, Navi, CRED, Zeta.

| File | Content | Answers? |
|---|---|---|
| `01-sql-questions.md` | 120+ SQL problems, easy → hard, by pattern | **Questions only** |
| `02-python-pyspark-questions.md` | 110+ Python, PySpark, Spark SQL coding problems | **Questions only** |
| `03-spark-internals-answers.md` | Spark architecture, execution, memory, joins, tuning | With answers |
| `04-modeling-warehouse-answers.md` | Dimensional modelling, SCD, grain, warehouse & lake design | With answers |
| `05-tools-answers.md` | Airflow, dbt, Kafka, Snowflake, Databricks/Delta, Docker, CDC | With answers |
| `06-system-design-answers.md` | 15 full data system design questions, worked | With answers |
| `07-performance-failures-answers.md` | Tuning, bottlenecks, silent failures, observability, cost | With answers |
| `08-how-to-approach.md` | **Method** for every round: SQL, coding, Spark, modelling, system design, project deep dive | Frameworks |
| `09-intro-and-behavioural.md` | Self-intro scripts, project pitch, STAR story bank, hard questions, salary negotiation | Scripts |
| `10-sql-cheatsheet.md` | **Pattern → approach** for 25 SQL patterns + execution order + traps | Cheat sheet |
| `11-python-cheatsheet.md` | **Pattern → tool** for 20 Python patterns + complexity + edge cases | Cheat sheet |
| `12-spark-cheatsheet.md` | **Pattern → approach** for PySpark/streaming + diagnostic ladder + sizing math | Cheat sheet |

**Read order:** `08` (method) → `10/11/12` (patterns) → `03–07` (depth) → `01/02` (drill) → `09` (delivery).

---

## Typical interview loop at these companies

| Round | Duration | What they test | Where to prepare |
|---|---|---|---|
| 1. Screening / recruiter | 30 min | Resume story, scale claims, notice period, comp | This README §"Your story" |
| 2. SQL round | 45–60 min | Windows, joins, aggregation, dedupe, gaps-and-islands, optimisation | `01` |
| 3. Coding / DSA-lite | 45–60 min | Python data manipulation, strings/dicts, complexity, sometimes LeetCode Easy/Medium | `02` |
| 4. Spark / big data | 60 min | PySpark API, Spark SQL, internals, tuning, skew, joins | `02`, `03`, `07` |
| 5. Data modelling | 45–60 min | Design a schema for X; SCD; grain; normalisation trade-offs | `04` |
| 6. System design | 60 min | Design a pipeline/platform end-to-end with scale, failure, cost | `06` |
| 7. Project deep dive | 45–60 min | *Your* projects — architecture, decisions, failures, numbers | `ARCHITECTURE.md` + project READMEs |
| 8. Behavioural / bar-raiser | 45–60 min | Ownership, conflict, incidents, trade-offs (STAR / Amazon LPs) | This README §"Behavioural" |
| 9. Hiring manager | 30–45 min | Fit, communication, business sense | — |

At 14–20 LPA, rounds 2, 3 and 7 dominate. At 20–35 LPA, rounds 5, 6 and 7 dominate and the bar shifts from "can you write it" to "can you decide it".

---

## What separates a 10 LPA answer from a 20 LPA answer

| Question | 10 LPA answer | 20 LPA answer |
|---|---|---|
| "How do you handle duplicates?" | "`dropDuplicates()`" | "Depends where. At ingest I dedupe on a payload hash within a batch window; for SCD I dedupe on natural key ordered by event time then ingest time; on a stream I use `dropDuplicatesWithinWatermark` so state stays bounded. The real fix is idempotent MERGE so duplicates are harmless." |
| "Your job is slow." | "Increase the cluster size." | "First I read the Spark UI: is it skew (max task time ≫ median), shuffle volume, spill, or GC? Skew → salt or AQE skew join. Big shuffle → broadcast the dim or bucket. Spill → raise shuffle partitions or memory fraction. Only if none apply do I scale, and I quantify cost per run before and after." |
| "How do you know the pipeline worked?" | "It didn't throw an error." | "Success is not absence of error. I check freshness SLA, row count against a rolling median, null-rate drift, referential integrity, and a reconciliation total against the source. Silent failures are the real risk." |
| "Why Kafka?" | "It's fast." | "It's a durable, replayable, partitioned log — multiple consumer groups read independently and I can rewind offsets for reprocessing. A queue like SQS deletes on ack, so I'd lose replay, which is the whole recovery story for a streaming pipeline." |

Rule: **decision + trade-off + evidence.** Never just a tool name.

---

## Your story (prepare and rehearse these, 90 seconds each)

1. **Project 1 in 90 seconds** — problem, sources, architecture, scale, one hard thing, business outcome.
2. **Project 2 in 90 seconds** — same shape.
3. **The hardest bug** — state-store OOM, or skew straggler, or the duplicate-load incident. Symptom → hypothesis → how you isolated it → fix → what you changed to prevent recurrence.
4. **A trade-off you made and would revisit** — e.g. Delta over Iceberg, or Spark Streaming over Flink.
5. **A number you improved** — runtime, cost, or data quality, with before/after.
6. **Something you got wrong** — real, with the correction. Never "I work too hard".

---

## Behavioural bank (map each to a STAR story from these projects)

- Tell me about a time you found a data quality issue that others missed.
- A time you had to make a decision with incomplete information.
- A time you disagreed with a design and what happened.
- A time you broke production (or nearly did) and how you responded.
- How do you prioritise when three stakeholders want different things?
- A time you simplified something complex.
- How do you handle a source team that keeps changing schemas without telling you?
- Tell me about the most complex pipeline you've owned.
- A time you pushed back on a requirement.
- How do you onboard someone to your pipeline?

For Amazon specifically, map stories to: Customer Obsession, Ownership, Dive Deep, Bias for Action, Are Right A Lot, Invent and Simplify, Deliver Results.

---

## Questions to ask them (signals seniority)

- What's the current state of data quality ownership — is it centralised or embedded in domains?
- What's your batch vs streaming split, and what drove it?
- How do you handle schema changes from upstream services — contracts, or reactive fixes?
- What's the on-call load for the data team, and what are the top three recurring pages?
- How is data platform cost measured and attributed?
- What does the roadmap look like for the next two quarters — migration, greenfield, or optimisation?

---

## 4-week prep plan (after the projects are built)

| Week | Focus |
|---|---|
| 0 | Read `08` once. Internalise the SQL execution order and the three cheat-sheet decision trees. |
| 1 | SQL daily (10 problems/day from `01`) with `10` open beside you, plus `04` modelling answers |
| 2 | Python + PySpark daily from `02` with `11`/`12` open, plus `03` Spark internals |
| 3 | `05` tools + `07` tuning/failures; rehearse the intro and project pitch from `09` out loud, recorded |
| 4 | `06` system design — 1 full design per day on a whiteboard, timed 45 min; behavioural stories from `09`; mock interviews |

Use the cheat sheets as **training wheels, then remove them**: week 1 with the file open, week 2 glance only when stuck, week 3 closed. If you still need them in week 4, you've been reading instead of solving.

Do system design **out loud on a whiteboard**, not in your head. The gap between "I know this" and "I can explain this in 45 minutes under pressure" is the entire interview.
