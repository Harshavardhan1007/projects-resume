# How To Approach Every Round — Frameworks & Talk Tracks

The gap between candidates isn't knowledge. It's **method under pressure**. This file gives you a repeatable process for each round type so you never freeze and never ramble.

---

## 0. The universal opening (works in every technical round)

Whatever the question, spend the first 60–90 seconds doing this — out loud:

1. **Repeat it back in your own words.** "So you want the second-highest salary per department, and if two people tie for second, you want both. Correct?"
2. **Ask 2–3 clarifying questions.** Never more than three before starting — that reads as stalling.
3. **State your assumptions explicitly.** "I'll assume salaries can be null and that departments with fewer than two employees should return nothing."
4. **Say your approach before you write it.** "I'll use `DENSE_RANK` partitioned by department, then filter to rank 2. That handles ties the way you described."
5. **Then write.**

Interviewers score *communication* separately from correctness. A candidate who talks through a slightly wrong answer usually beats a silent candidate with a right one.

**The three clarifying questions that work in almost any DE question:**
- "What's the expected data volume — thousands or billions?" (tells them you think about scale)
- "How should I handle nulls / duplicates / ties here?" (tells them you think about edge cases)
- "Is this a one-off analysis or something that runs daily in a pipeline?" (tells them you think about production)

---

## 1. SQL round

**Time budget for a 45-minute round with 3 questions: ~12 min each, 9 min buffer.**

### The process

| Step | What you do | What you say |
|---|---|---|
| 1. Clarify | Confirm the schema, keys, cardinality, nulls, ties | "Is `order_id` unique in `orders`? Can a customer have multiple rows here?" |
| 2. Classify | Match to a pattern from the cheat sheet | *(internally)* "This is top-N-per-group" |
| 3. Announce | State the approach + why | "I'll use a window function rather than a correlated subquery — one pass instead of N." |
| 4. Skeleton | Write the CTE structure first, empty | `WITH ranked AS (...), filtered AS (...) SELECT ...` |
| 5. Fill | Write inside-out: innermost CTE first | Narrate as you go |
| 6. Trace | Walk 3–4 sample rows through it manually | "If Alice is 100k and Bob is 100k, both get dense_rank 1..." |
| 7. Edge cases | Nulls, ties, empty groups, duplicates | "If a department has one employee, this returns nothing — is that what you want?" |
| 8. Optimise | Only if asked, or if it's obviously bad | "On a billion rows I'd want this filtered before the window, and the table clustered on `dept_id`." |

### When you're stuck

- **Reduce the problem.** "Let me first solve it for a single department, then generalise with `PARTITION BY`."
- **Write the intermediate result you wish you had.** "If I had a table of (dept, salary, rank), the final answer is trivial. So my job is to build that table."
- **Say what you're considering.** "I'm choosing between a self-join and a window function. The window is O(n log n) versus O(n²), so I'll go with the window." Even if you pick wrong, you've shown reasoning.
- **Never sit in silence for more than ~15 seconds.**

### Talk track when they say "can you do better?"

They're usually pointing at one of four things — check them in order:
1. Correlated subquery or self-join that could be a **window function**.
2. A **filter applied after** an expensive operation that could be applied before.
3. Multiple scans of the same table that could be **one pass** with conditional aggregation (`SUM(CASE WHEN ...)`).
4. A `DISTINCT` masking a **join fan-out** — fix the join instead.

---

## 2. Python / coding round

**They are not testing LeetCode Hard for DE roles at 14–25 LPA. They're testing: can you manipulate data structures cleanly, do you know the standard library, do you handle edge cases, is your code readable.**

### The process

1. **Clarify input/output types precisely.** "Input is a list of dicts, output is a dict of lists — right?"
2. **Give one worked example by hand** before coding. This catches misunderstandings for free.
3. **State the approach and complexity up front.** "I'll build a dict keyed by customer — one pass, O(n) time, O(k) space where k is distinct customers."
4. **Write it — but write the signature and docstring first**, then the body.
5. **Handle edge cases explicitly** rather than hoping: empty input, single element, all-same, nulls/None, duplicates, wrong types, very large input.
6. **Dry-run out loud** on your example.
7. **Then mention improvements:** "In production I'd stream this with a generator so it doesn't load 50 GB into memory."

### Instant credibility moves in a DE coding round

- Reach for `collections` (`Counter`, `defaultdict`, `deque`) instead of hand-rolling — signals fluency.
- Use a generator when the input could be large, and *say why*.
- Add type hints. Costs 3 seconds, reads as professional.
- Name variables like an adult (`orders_by_customer`, not `d`).
- Mention testing: "I'd parametrise this with pytest over these six cases."

### When you're stuck

Brute force first, out loud: "The naive approach is nested loops, O(n²). That works but won't scale. Let me see if a hash map gets me to O(n)." A working brute force beats an unfinished clever solution, and interviewers usually accept it then ask you to optimise.

---

## 3. Spark / big data round

This round has three question shapes. Recognise which one you're in.

### Shape A — "Write the PySpark for X"
Treat it like the SQL round, plus: after writing it, **volunteer the physical plan**. "This will produce a shuffle at the `groupBy`, so with a 500 GB input and 200 cores I'd set shuffle partitions around 1200 to keep each around 200 MB."

### Shape B — "Explain how X works internally"
Answer in three layers, in this order:
1. **One-sentence definition.** "A shuffle redistributes rows across partitions so all rows with the same key are co-located."
2. **The mechanism.** Map-side writes partitioned files to local disk; reduce-side fetches over the network; it's a stage boundary.
3. **The practical consequence.** "That's why it's the most expensive operation in Spark and why I try to broadcast or pre-bucket instead."

Layer 3 is what separates candidates. Anyone can recite layer 1.

### Shape C — "Your job is slow / failing. Debug it."
Never guess. Walk the diagnostic ladder out loud:

```
Did data volume change?  →  Did code change?  →  Which stage (Spark UI)?
   →  Task duration distribution: max vs median
        →  max ≫ median          → SKEW        → salt / AQE skew join / broadcast
        →  huge shuffle bytes    → SHUFFLE     → broadcast, bucket, pre-aggregate, prune
        →  spill to disk         → MEMORY      → more partitions, more memory, fix skew
        →  long scan, many tasks → SMALL FILES → compact, tune maxPartitionBytes
        →  PythonRunner in plan  → UDF         → native functions or pandas UDF
        →  high GC time          → JVM         → smaller executors, off-heap, less caching
        →  all tasks slow evenly → RESOURCE/IO → cluster size, source DB, S3 throttling
```

Say: "I'd check X, and if I saw Y, that tells me Z." That conditional structure is exactly what they're scoring.

---

## 4. Data modelling round

Use Kimball's four steps, in order, out loud. It's a script — use it every time.

1. **"What business process are we modelling?"** — Orders? Shipments? Sessions? Get them to commit.
2. **"What's the grain?"** — Say it as a sentence: *"One row per order line item."* Write it on the board. Every subsequent decision references it.
3. **"What are the dimensions?"** — Who, what, where, when, why, how. Walk the list: date, customer, product, store, channel, promotion, employee.
4. **"What are the facts?"** — Only measures true at that grain. Classify each as additive / semi-additive / non-additive.

Then layer on the senior signals, unprompted:
- "Customer segment changes over time and we need as-was reporting, so `dim_customer` is SCD Type 2."
- "`order_id` has no attributes, so it's a degenerate dimension on the fact."
- "These four boolean flags become a junk dimension."
- "`dim_date` role-plays as order date, ship date and delivery date."
- "I'd partition the fact by `order_date` and cluster by `store_id, product_id` because those are the filter columns."
- "Margin % is non-additive, so I store revenue and cost and compute the ratio at query time."

Finish with: **"What happens when the data is late or the dimension arrives after the fact?"** Answering your own late-arriving-dimension question is a very strong close.

---

## 5. System design round (45–60 min)

### Time budget — write it on the board

| Minutes | Phase |
|---|---|
| 0–7 | Requirements & clarification |
| 7–12 | Scale estimation (numbers on the board) |
| 12–25 | High-level architecture (boxes and arrows) |
| 25–35 | Deep dive on 1–2 components they pick |
| 35–45 | Failure handling, data quality, monitoring |
| 45–55 | Scale/cost, what breaks at 10× |
| 55–60 | Trade-offs summary and what you'd revisit |

### Board layout (draw this skeleton before you know the answer)

```
[SOURCES] → [INGEST] → [STORAGE] → [PROCESS] → [SERVE] → [CONSUME]
                                        ↑
                    [ORCHESTRATION]  [QUALITY]  [CATALOG]  [MONITORING]
```

Fill left to right. The bottom row is what most candidates forget, and it's where senior points live.

### The requirements you must extract (memorise these seven)

1. **Who consumes it and what decision does it drive?**
2. **Latency** — how fresh does it need to be? (This single answer decides batch vs streaming.)
3. **Volume** — events/sec, bytes/event, growth rate, peak:average ratio.
4. **Accuracy** — is approximate acceptable? Is exactly-once required or is at-least-once + dedupe fine?
5. **Retention & compliance** — how long, GDPR/PII, data residency.
6. **Query patterns** — QPS, concurrency, ad hoc vs fixed.
7. **Constraints** — team size, existing stack, budget.

### Phrases that make you sound senior

- "Before I design, let me confirm the decision latency, because that determines whether this is a batch or streaming problem."
- "Let me put some numbers on the board so we're designing for the right order of magnitude."
- "I'll start with the simplest thing that works and then add complexity only where the requirements force it."
- "The alternative here is X. I'm rejecting it because Y — but if Z changed, I'd revisit that."
- "Here's how this fails, and here's how I'd know."
- "This is the part I'd expect to break first at 10×."
- "I'm making an assumption here — flag me if it's wrong."

### Phrases that lose you points

- Naming a tool before naming a requirement. ("I'd use Kafka and Flink" before you know the latency need.)
- "It scales." (How? What's the bottleneck?)
- "We'd use exactly-once." (How? Exactly-once *what*?)
- Designing something no one asked for. Over-engineering is a downgrade signal, not an upgrade one.
- Ignoring cost entirely.

### When they push back

They will challenge a choice — that's the test, not a rejection. Response template:

> "That's fair. The trade-off I made was [X] to get [benefit], at the cost of [downside]. If [their concern] is the dominant constraint, I'd switch to [alternative], which costs us [new downside]. Which matters more here?"

Never defend a choice to the death, and never fold instantly. Both are bad signals.

---

## 6. Project deep dive round (the highest-leverage round)

They will spend 45 minutes on *your* projects. This is where 14 LPA and 24 LPA separate.

### Structure your answer as STAR-T

- **S**ituation — the business problem in one sentence, with a number.
- **T**ask — what you specifically owned.
- **A**ction — the architecture and the 2–3 hardest decisions.
- **R**esult — measured outcome.
- **T**rade-offs — what you'd do differently and why. *This is the part that gets you the offer.*

### The questions they will definitely ask

| Question | What they're testing | Your prep |
|---|---|---|
| "Walk me through the architecture." | Clarity, ownership | 90-second version + the diagram |
| "Why did you choose X over Y?" | Judgement | Your ADRs |
| "What was the hardest problem?" | Depth | The state-store OOM / skew straggler story |
| "How much data, really?" | Honesty | Exact numbers, and say which is synthetic |
| "How do you know the data is correct?" | Rigour | Reconciliation + DQ framework |
| "What happens if it fails at 3am?" | Production thinking | Retries, idempotency, alerting, runbook |
| "How would you scale it 10×?" | Systems thinking | Named bottleneck + specific change |
| "What would you do differently?" | Self-awareness | Two real answers, prepared |
| "What did you not build, and why?" | Prioritisation | Scope decisions |

### The honesty rule

If it's a personal project, **say so up front** and reframe: "This is a personal project, so the data is a mix of a real public dataset and a generator I wrote to reach production volume. What I optimised for was hitting the same failure modes a production system hits — skew, late data, schema drift — rather than the volume number itself."

That framing converts a weakness into a demonstration of judgement. Inflating a personal project into "production at my company" is the fastest way to fail a deep dive, because the follow-up questions expose it in about four minutes.

---

## 7. When things go wrong

**You don't know the answer:**
> "I haven't worked with that directly. Here's how I'd reason about it — [reason from first principles] — and here's what I'd verify before committing to it."
Never bluff a specific technical claim. Interviewers remember the bluff, not the gap.

**You made a mistake mid-answer:**
> "Actually, let me correct that — [correction]. I was conflating it with [X]."
Self-correcting is a positive signal. Defending a wrong answer is fatal.

**You're running out of time:**
> "I'm conscious of time — let me state the rest of the approach at a high level and we can go deeper wherever's most useful to you."

**They keep pushing on one thing:**
Either they think you're wrong, or they've found something interesting. Ask: "Am I missing something here — is there a case you're thinking of that my approach doesn't handle?" Directly asking is fine and often unblocks you.

**The question is ambiguous on purpose:**
It usually is. Ambiguity is the test. State two interpretations, pick one, and say why.

---

## 8. The 10-minute pre-interview warm-up

- Re-read your own architecture diagram.
- Say your 90-second project pitch out loud once.
- Write the SQL query execution order on paper from memory.
- Recall your three numbers (runtime improvement, cost reduction, data volume).
- Have ready: your resume, the architecture diagram, a blank page for notes, water.
- Have two questions ready to ask them.
