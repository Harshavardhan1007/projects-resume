# Self-Introduction & Behavioural Round — Scripts and Structure

---

## Part 1 — "Tell me about yourself"

This is asked in every single round. It is not small talk — it sets the frame for the next 45 minutes. Interviewers will pull their follow-up questions from whatever you say here, so **plant hooks deliberately**.

### The formula: Present → Past → Future (60–90 seconds, never longer)

| Part | Seconds | Content |
|---|---|---|
| **Present** | 15 | Who you are professionally, right now, in one line |
| **Past** | 35 | 2–3 things you've built, with scale and outcome |
| **Bridge** | 15 | The technical theme that ties your work together |
| **Future** | 15 | Why this role, specifically |

Rules: no personal biography, no chronological life story, no "I was born in...", no listing every tool you've ever touched. Mention **three to four** technologies maximum — the ones you want to be asked about.

### Script A — 0–2 years experience / career switcher

> "I'm a data engineer focused on building batch and streaming pipelines on the Spark and lakehouse stack.
>
> Most of my hands-on depth comes from two systems I built end to end. The first is a retail lakehouse that ingests eleven heterogeneous sources — a transactional Postgres via CDC, REST APIs, supplier SFTP feeds, and unstructured review text and PDF invoices — into a Delta medallion architecture, modelled into a Kimball star schema in Snowflake with dbt and orchestrated with Airflow. It processes around 150 million fact rows, and I got the end-to-end runtime from 42 minutes down to 9 by fixing partition skew and adding Z-ordering.
>
> The second is a real-time fleet telemetry pipeline — Kafka with Avro contracts, Spark Structured Streaming doing watermarked deduplication and a stateful trip state machine for fraud detection, with exactly-once sinks into Delta. That one taught me the most, because I caused a state-store OOM and had to actually understand watermarks and state TTL rather than copy a config.
>
> The thread through both is correctness under failure — idempotency, late data, schema drift, replay. That's the part of data engineering I find genuinely interesting.
>
> I'm looking for a role where I'm working on data at real production scale with a team I can learn from, which is why this one caught my attention."

**Hooks planted:** CDC, medallion, star schema, skew, Z-order, watermarks, state store, exactly-once. You've just chosen the next eight questions.

### Script B — 2–4 years experience

> "I'm a data engineer with about three years building pipelines on [stack]. Currently at [company] I own [specific domain — e.g. the order and payments data domain], which is roughly [N] pipelines feeding [N] downstream teams.
>
> Two things I'd call out. First, I rebuilt our [X] pipeline from a nightly full refresh to an incremental CDC-based load — cut runtime from [A] to [B] and warehouse cost by [C]%, and more importantly it let us move from daily to hourly freshness, which [business team] had been asking for. Second, I built our data quality layer — contracts at ingest, quarantine with reason codes, and anomaly detection on volume and freshness — after an incident where we shipped 10% of a day's orders for three days before anyone noticed.
>
> The thing I care about most is that pipelines fail loudly rather than silently. Most of what I've learned the hard way is on that side.
>
> I'm looking to move because [honest, forward-looking reason], and this role stood out because [specific thing about them]."

### Script C — 4+ years / senior

Same structure, but the Past section shifts from *what you built* to *what you decided and who you influenced*: platform decisions, migrations, standards you set, people you mentored, cost you owned. Lead with scope and impact, not tools.

### Adaptation rules

- **HR/recruiter round:** shorter, less jargon, more "what I'm looking for and why". 45 seconds.
- **Technical round:** heavier on the stack and the hard problems. Plant the hooks.
- **Hiring manager:** heavier on ownership, collaboration, and business impact.
- **Bar-raiser/behavioural:** heavier on the theme and the "why I work this way".

### Practise protocol

Record yourself. Play it back. Cut every sentence that doesn't contain a noun the interviewer could ask about. Do it until it's 75 seconds and sounds like speech, not recitation. Then deliberately **vary the wording** each run so it never sounds memorised.

---

## Part 2 — "Walk me through your project" (90-second version)

Different from the intro — this is one project, deep.

> **Problem (15s):** "A retailer was losing margin to stockouts and dead stock because inventory, sales, supplier and review data lived in five disconnected systems."
>
> **Approach (30s):** "I built a medallion lakehouse — landing keeps raw immutable bytes for replay, bronze is parsed Delta with lineage columns, silver is deduped and conformed with SCD Type 2 dimensions and a quarantine path for bad rows, and gold is a Kimball star schema with three fact types including an accumulating snapshot for shipment lifecycle. Snowflake and dbt serve the marts; Airflow orchestrates with dataset-based triggering."
>
> **Hard part (25s):** "The hardest problem was skew. Two flagship stores accounted for about 40% of transactions, so one task in the join stage ran 18 minutes while the median was 20 seconds. I salted the store key on the fact side, replicated the dimension across salt values, and dropped the stage from 22 minutes to 7."
>
> **Result (10s):** "End to end it went from 42 minutes to 9, Snowflake cost fell about 38% through incremental dbt models, and any single day can be reprocessed idempotently."
>
> **Trade-off (10s):** "If I rebuilt it I'd use Iceberg instead of Delta — hidden partitioning would have saved me the partition-evolution work, and it'd be engine-neutral. I picked Delta for the Spark-native MERGE, and I wrote that decision up as an ADR."

Have this memorised cold. It gets asked in every round.

---

## Part 3 — Behavioural answers: STAR-L

**S**ituation (10%) → **T**ask (10%) → **A**ction (60%) → **R**esult (15%) → **L**earning (5%).

Most candidates spend 70% on Situation. Invert it. The Action section is where the signal is, and it should be **specific and first-person**: "I did X" not "we decided X".

**Rules:**
- Every result needs a **number** or a concrete observable outcome.
- Use "I" for your contribution, "we" for context. Interviewers notice candidates who hide behind "we".
- 2 minutes maximum. If they want more, they'll ask.
- Prepare **6 stories** and map them to 20 questions — you don't need 20 stories.

### Your six-story bank (fill these in with your own specifics)

| # | Story | Covers |
|---|---|---|
| 1 | **The silent failure** — a pipeline succeeded while loading partial data; you found it, fixed it, then built volume/freshness anomaly detection so it couldn't recur | Ownership, dive deep, attention to detail, learning from failure |
| 2 | **The performance fight** — skew straggler or state-store OOM; symptom → hypothesis → isolation → fix → measured result | Problem solving, technical depth, persistence |
| 3 | **The disagreement** — you argued for a different design (e.g. incremental batch instead of streaming) and had to persuade with evidence | Conflict, influence, backbone, pragmatism |
| 4 | **The trade-off under pressure** — you shipped something imperfect to hit a deadline and documented the debt | Bias for action, judgement, honesty |
| 5 | **The thing you got wrong** — a real mistake, its impact, what you changed | Self-awareness, accountability |
| 6 | **The collaboration** — working with an upstream team whose schema changes kept breaking you; you introduced contracts | Communication, systems thinking, customer obsession |

### The 20 questions → which story

| Question | Story |
|---|---|
| Tell me about a time you found a problem others missed | 1 |
| Describe a technically challenging problem you solved | 2 |
| Tell me about a time you disagreed with your manager/peer | 3 |
| Tell me about a time you had to move fast with incomplete info | 4 |
| Tell me about a failure | 5 |
| Tell me about a difficult stakeholder | 6 |
| How do you handle competing priorities? | 4 or 6 |
| Tell me about a time you improved a process | 1 |
| Describe a time you had to learn something quickly | 2 |
| Tell me about a time you took ownership beyond your role | 1 |
| A time you received difficult feedback | 5 |
| A time you simplified something complex | 3 or 4 |
| A time you influenced without authority | 3 or 6 |
| Your biggest technical achievement | 2 |
| A time you broke production | 5 |
| A time you said no | 3 |
| A time you mentored someone | 6 |
| How do you make decisions with trade-offs? | 3 or 4 |
| A time you went deep into data to find a root cause | 1 or 2 |
| What are you most proud of? | 2 |

### Amazon Leadership Principles mapping (if you're interviewing there)

| LP | Your story |
|---|---|
| Customer Obsession | 6 — you built contracts because *consumers* kept getting bad data |
| Ownership | 1 — you fixed something that wasn't strictly yours |
| Invent and Simplify | 4 — config-driven ingestion replaced N hand-written pipelines |
| Are Right, A Lot | 3 — you argued incremental batch over streaming and were validated |
| Learn and Be Curious | 2 — you had to genuinely learn state management to fix the OOM |
| Insist on the Highest Standards | 1 — anomaly detection framework |
| Bias for Action | 4 |
| Dive Deep | 2 — the diagnostic sequence, in detail |
| Have Backbone; Disagree and Commit | 3 |
| Deliver Results | any story with a number |

Amazon asks for **two stories per LP** in a loop. Have a backup for each.

---

## Part 4 — The hard questions, answered

**"Why are you leaving your current company?"**
Forward-looking, never bitter. "I've learned a lot about [X], but the scale of data and the problem space have plateaued for me — I'm looking for [specific thing this role has]." Never criticise your manager, team, or company. One negative sentence about a previous employer can end a loop.

**"Why should we hire you?" / "Why this company?"**
Two specific things about *them* (their scale, their product, a public engineering blog post, their tech stack) plus one honest statement about what you'd bring. Generic praise reads as no research.

**"What's your biggest weakness?"**
Real, non-fatal, with an active correction. "I default to building rather than asking — early on I'd spend two days on a pipeline before checking whether the consumer actually needed that grain. Now I write a one-page spec and get sign-off before I write code, and it's saved me a lot of rework." Avoid "I'm a perfectionist" and avoid anything core to the job.

**"You don't have experience with [X] that we use."**
"That's true — I haven't used [X] in production. I've worked with [closest analogue], and the underlying concepts are [name two]. Here's how I'd get productive: [concrete plan]. When I picked up [something you actually learned recently], I was contributing within [timeframe]." Confidence without bluffing.

**"Where do you see yourself in 5 years?"**
Direction, not a title. "Deeper on data platform and architecture — I want to be the person who designs the system, not just the pipelines. Whether that's a staff engineer track or leading a small team depends on where I'm most useful."

**"Tell me about a gap in your resume."**
Factual, brief, no apology, then pivot to what you did during it. Over-explaining signals shame; one sentence signals confidence.

**"This is a personal project, not production experience."**
"Correct. What I optimised for was hitting the same failure modes production hits — skew, late-arriving data, schema drift, replay, idempotency — rather than the headline volume. What I don't have is on-call experience and the organisational side of data ownership, and that's specifically what I'd want to learn here." Naming your own gap before they do is disarming and credible.

---

## Part 5 — Compensation conversation (India, 14+ LPA target)

**"What's your current CTC?"**
Answer factually if asked directly, but immediately reframe: "My current fixed is ₹X with ₹Y variable. That said, I'm evaluating this role on the scope and the total package rather than a percentage on my current number."

**"What are your expectations?"**
Never give a single number first if you can avoid it. Deflect once, then give a **range with a floor you're happy with**:
> "I'd rather understand the scope and the band for this level first — do you have a range budgeted?"
> If pressed: "Based on my research for this level and stack in [city], I'm targeting ₹18–22 LPA fixed. I'm flexible on the split between fixed and variable if the overall package works."

Rules: quote a range whose **bottom** you'd accept, since you'll get the bottom. Anchor on market rate for the *role*, not a multiple of your current salary. Always clarify fixed vs variable vs ESOP vs joining bonus — a "24 LPA offer" with 30% variable is 17 LPA fixed. And never lie about your current CTC; offer letters and payslips get verified.

**When you get the offer:**
"Thank you — I'm genuinely interested. The fixed component is a bit below what I was targeting given [scope/competing offer]. If you can get the fixed to ₹X, I'm ready to sign." One clear ask, one number, a stated commitment to close. Don't negotiate five items at once.

**Research your number:** levels.fyi, Glassdoor India, AmbitionBox, and — most reliably — asking recent joiners on LinkedIn. Bengaluru product-company bands for DE with 2–4 years typically sit around 14–24 LPA fixed; service companies run materially lower for the same experience.

---

## Part 6 — Questions to ask them (always have 3 ready)

**Technical**
- What does the data platform look like today, and what's the biggest pain point?
- What's the batch/streaming split, and what drove that?
- How do you handle schema changes from upstream services — contracts or reactive fixes?
- What does on-call look like for this team, and what are the top three recurring pages?

**Role & team**
- What would success look like for this role in the first six months?
- How is work chosen — roadmap-driven, or does the team pull from stakeholders?
- Who would I be working with most closely?

**Growth**
- How do people on this team grow — depth in the platform, or breadth across domains?
- What's an example of someone who joined at this level and where they are now?

**Never ask** in early rounds: leave policy, work-from-home specifics, appraisal cycle, "will I get promoted in a year". Save logistics for HR.

---

## Part 7 — After the interview

- Send a short thank-you within 24 hours to the recruiter (and interviewer if you have their email). Three sentences: thanks, one specific thing you enjoyed discussing, restate interest.
- Write down every question you were asked, while it's fresh. This becomes your best study material — you will see the same questions again at the next company.
- If rejected, ask for feedback once, politely, and don't argue with it. Log the gap and close it.
