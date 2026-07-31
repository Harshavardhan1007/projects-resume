# Python Cheat Sheet — Pattern → Tool → Approach

For DE coding rounds. Match the signal, pick the tool, apply the approach. You supply syntax.

---

## 0. The 10-second decision tree

```
Counting things?                  → collections.Counter
Grouping into lists/sets?         → collections.defaultdict(list / set / int)
Need order preserved on dedupe?   → dict.fromkeys(seq)  (dicts are ordered)
Top K / K smallest?               → heapq.nlargest / nsmallest  (or a heap for streaming)
Sliding window / queue / both ends? → collections.deque(maxlen=n)
Membership test in a loop?        → set (O(1)) — never a list (O(n))
Data too big for memory?          → generator / yield / itertools
Fixed-shape record?               → dataclass / NamedTuple / pydantic model
Parallel HTTP calls?              → ThreadPoolExecutor (I/O bound)
Parallel CPU work?                → ProcessPoolExecutor (CPU bound)
Cross-cutting behaviour (retry/log/time)? → decorator
Setup + guaranteed teardown?      → context manager
Two sorted sequences to combine?  → two pointers
Pairs summing to a target?        → hash map, one pass
Ordered aggregation by key?       → sort then itertools.groupby
```

---

## 1. Complexity cheat table (state this out loud when you choose)

| Operation | list | dict / set | deque |
|---|---|---|---|
| index access | O(1) | — | O(1) ends only |
| `in` membership | **O(n)** | **O(1)** | O(n) |
| append | O(1) amortised | — | O(1) both ends |
| insert/pop at front | **O(n)** | — | **O(1)** |
| delete by key/value | O(n) | O(1) | O(n) |
| sort | O(n log n) | — | — |

Common totals: one pass + hash map = **O(n) time, O(k) space**. Sort-then-scan = **O(n log n)**. Nested loops = **O(n²)** — say it and say why you're avoiding it.

---

## 2. Standard library you must reach for reflexively

| Module | Use it for |
|---|---|
| `collections` | `Counter` (frequencies, `.most_common(k)`), `defaultdict` (grouping without key checks), `deque` (sliding window, fast pops), `namedtuple` |
| `itertools` | `groupby` (requires pre-sorted!), `chain` (flatten one level), `islice` (lazy slicing), `product`, `combinations`, `accumulate` (running totals) |
| `heapq` | `nlargest`, `nsmallest`, `heappush/heappop` for streaming top-K in O(n log k) |
| `functools` | `lru_cache` (memoise), `reduce`, `partial`, `wraps` (always in decorators) |
| `dataclasses` | typed records with `__init__`, `__eq__`, `__repr__` free; `frozen=True` for hashable |
| `pathlib` | file paths — never string concatenation |
| `datetime` / `zoneinfo` | timezone-aware datetimes; **always store UTC** |
| `json`, `csv`, `gzip` | with `csv.DictReader`, and `newline=''` on Windows |
| `re` | but prefer `str` methods when they suffice — faster and clearer |
| `logging` | never `print` in pipeline code |
| `typing` | `Optional`, `Iterator`, `dict[str, list[int]]` |
| `contextlib` | `@contextmanager`, `suppress`, `ExitStack` |
| `concurrent.futures` | `ThreadPoolExecutor` / `ProcessPoolExecutor` |

---

## 3. Pattern library

### PY1 — Group records by a key
**Signal:** "group by", "bucket by", "organise records per customer".
**Approach:** `defaultdict(list)`, one pass, O(n). Do **not** sort first — sorting is O(n log n) and unnecessary.
Use `itertools.groupby` only when the data is **already sorted** by the key (e.g. reading a sorted file) — it groups *consecutive* runs, which is the #1 misuse in interviews. Say that distinction out loud; it's a known filter question.

### PY2 — Count frequencies / find the most common
**Signal:** "most frequent", "how many times", "mode".
**Approach:** `Counter(iterable)` then `.most_common(k)`. For streaming/large data, `Counter` still works but mention approximate counting (count-min sketch) at real scale.
**Follow-up they ask:** "top K from a billion items?" → heap of size K, O(n log k) time, O(k) space; or partial aggregation per partition then merge (this is exactly `reduceByKey`).

### PY3 — Top K
**Signal:** "top 5", "K largest".
`heapq.nlargest(k, items, key=...)` — O(n log k). Full `sorted(...)[:k]` is O(n log n): fine for small n, say why you'd use the heap when k ≪ n.

### PY4 — Deduplicate
| Need | Tool |
|---|---|
| Any order | `set(items)` |
| Preserve first-seen order | `list(dict.fromkeys(items))` |
| Dicts/records on a subset of keys | loop with a `seen` set of the key tuple |
| Keep the *latest* per key | dict keyed by id, overwrite as you iterate in time order |
Records aren't hashable — build a tuple of the key fields (or `frozenset(d.items())` for whole-dict identity).

### PY5 — Flatten
- **Nested lists, one level:** `itertools.chain.from_iterable`.
- **Arbitrary depth:** recursion, or an explicit stack to avoid recursion limits (mention Python's ~1000-frame default limit — good detail).
- **Nested dict → dotted keys:** recursive walk building a prefix; handle lists by indexing (`items.0.price`) and decide what to do with empty dicts. This is a *very* common DE question because it's what you do to JSON.

### PY6 — Sliding window
**Signal:** "last N", "rolling", "within a 5-minute window".
`deque(maxlen=n)` for fixed-count windows; for time-based windows, a deque plus a while-loop popping from the left while `window[0].ts < current.ts - window_size`. Running sum maintained incrementally (add new, subtract evicted) → O(n) instead of O(n·k).

### PY7 — Two pointers / merge
**Signal:** "two sorted lists", "find pairs", "merge intervals".
Merge sorted sequences with two indices in O(n+m) — or `heapq.merge` for k sequences. Intervals: sort by start, then sweep maintaining `current_end`.

### PY8 — Hash map one-pass
**Signal:** "find pairs summing to X", "first duplicate", "does a match exist".
Iterate once, check `if complement in seen`, then add current to `seen`. O(n)/O(n). The canonical answer to "can you do better than O(n²)?"

### PY9 — Stream a huge file
**Signal:** "50 GB file", "can't fit in memory".
```
open file → iterate line by line (files are already iterators)
  → parse in a generator
  → filter in a generator
  → aggregate into a dict / Counter (only the aggregate is held in memory)
```
Key points to say: `for line in f` is lazy; generator expressions `(x for x in ...)` don't materialise; `gzip.open` streams compressed data; memory is O(distinct keys), not O(rows). Add resumability by tracking byte offset (`f.tell()`) or line number in a checkpoint.

### PY10 — Chunking / batching
`itertools.islice` in a `while True` loop, or `itertools.batched` (3.12+). Needed for batched DB inserts, API calls, and anything where per-item round trips would kill you. Always mention batch size as a tunable.

### PY11 — Retry with backoff
**Structure:** decorator wrapping the call. Loop up to `max_attempts`; catch **only** retryable exceptions; sleep `base * 2**attempt` plus random **jitter** (say the word — jitter prevents thundering-herd); re-raise on the final attempt; log each retry.
**Key judgement to voice:** distinguish retryable (timeout, 429, 503, connection reset) from non-retryable (400, auth failure, schema violation). Retrying a bug five times just delays the alert.

### PY12 — Context manager
**Signal:** "make sure the connection closes", "clean up even on error", "atomic write".
`@contextmanager` with `try / yield / except → rollback / finally → close`. Atomic write pattern: write to a temp file, `os.replace()` on success — rename is atomic on POSIX, so readers never see a partial file. That's a real pipeline pattern and worth volunteering.

### PY13 — Decorator
Template: `def deco(fn): @wraps(fn) def wrapper(*args, **kwargs): ... return wrapper`. Always `functools.wraps` (preserves `__name__`/docstring). For parameterised decorators (`@retry(times=3)`), it's three nested levels — practise writing it once so you don't fumble it live.

### PY14 — Class design (they ask this for pipeline framework questions)
**Signal:** "design a class for reading from multiple sources".
`ABC` base class defining the interface (`read()`, `validate()`), concrete subclasses per source, and a factory/registry mapping a config string to a class. Say the principles: **program to the interface**, **open/closed** (adding a source = adding a class, not editing existing code), and composition over inheritance for behaviour like retry/logging.

### PY15 — Parse a messy file
**Approach order:** (1) read bytes and detect encoding issues explicitly rather than hoping; (2) strip BOM; (3) `csv.DictReader` with the right `delimiter`/`quotechar` for embedded commas and newlines; (4) normalise headers (strip, lower, snake_case, handle collisions); (5) coerce types with a per-column function that returns `(value, error)` instead of raising; (6) route bad rows to a rejects list with a reason — **never drop silently**; (7) yield records lazily.
Fixed-width: slice by a positions map from config; strip padding; handle short/long lines explicitly.

### PY16 — Date/time handling
Always timezone-aware, always UTC internally, convert only for display. Parse multiple formats by trying a list of formats in order and recording which matched (useful for data profiling). Watch: DST gaps and repeats, `date` vs `datetime` comparisons, epoch in seconds vs milliseconds (a common source of 1970 dates), and ISO 8601 as the only safe interchange format.

### PY17 — Concurrency
| Workload | Tool | Why |
|---|---|---|
| Many HTTP/DB calls | `ThreadPoolExecutor` | I/O bound; GIL releases during I/O |
| Many HTTP calls, very high fan-out | `asyncio` + `aiohttp` | thousands of concurrent connections without thread overhead |
| Heavy CPU (parsing, compression, math) | `ProcessPoolExecutor` | bypasses the GIL |
| Huge data | Spark | don't reinvent distributed compute in Python |
Always bound concurrency (`max_workers`), always handle partial failure (`as_completed` + collect exceptions), and always rate-limit external APIs.

### PY18 — Testing
`pytest` + `@pytest.mark.parametrize` for edge-case tables + fixtures for setup + `monkeypatch`/`responses` for external calls + `tmp_path` for file tests. For Spark, a session-scoped SparkSession fixture and `chispa` for DataFrame equality. Say "I'd test the pure transformation functions separately from the I/O" — that separation *is* the design point.

### PY19 — Idempotent/resumable processing
Track processed units (file names, offsets, chunk ids) in a checkpoint store; check before processing; commit after. Use a content hash for dedupe when ids aren't reliable. Make writes upserts. This exact question — "your job died halfway through 10,000 files, what now?" — comes up constantly.

### PY20 — Memory profiling / big-data-in-Python
`sys.getsizeof`, `memory_profiler`, `tracemalloc`. Fixes in order: generators instead of lists; `__slots__` or dataclasses instead of dicts per record; arrays/`pyarrow` instead of Python objects; chunked processing; and finally "this belongs in Spark, not in Python".

---

## 4. Pandas vs PySpark vs plain Python (asked as a judgement question)

| Size / need | Use |
|---|---|
| < ~1 GB, single machine, exploration | pandas (or Polars — faster, lazy, better memory) |
| Streaming a big file, simple aggregation | plain Python generators |
| > memory, or needs a cluster, or the output feeds a pipeline | PySpark |
| Same logic must run on 1 GB today and 1 TB next year | PySpark from the start |

Say the real trade-off: pandas is faster to write and faster for small data (no JVM, no shuffle, no serialisation overhead); Spark wins only past the point where a single machine struggles. Reaching for Spark on a 200 MB file is a downgrade signal.

---

## 5. Code-quality signals that cost you nothing

- Type hints on every function signature.
- Docstring with the contract (what it takes, returns, raises).
- Guard clauses instead of nested `if`s.
- Named constants instead of magic numbers.
- One function, one job — and pure transformation functions separated from I/O (this is what makes it testable, and saying so is the point).
- Explicit exceptions, never a bare `except:`.
- `logging` with structured context (`run_id`, `source`, `row_count`), never `print`.
- No mutable default arguments.

---

## 6. Edge-case checklist (run through it out loud before saying "done")

- [ ] Empty input
- [ ] Single element
- [ ] All elements identical
- [ ] `None` / null values in the data
- [ ] Duplicate keys
- [ ] Unexpected types (string where a number was expected)
- [ ] Very large input (memory)
- [ ] Unicode / encoding
- [ ] Negative numbers, zero (division)
- [ ] Whitespace, case differences in keys
- [ ] Ordering assumptions — is the input guaranteed sorted?
- [ ] Concurrent modification / re-entrancy if it's shared state

Naming three of these unprompted is often worth more than a perfect implementation.
