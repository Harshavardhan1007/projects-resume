# SQL Interview Questions — Data Engineering (Questions Only)

**No answers by design.** Solve each one yourself, on real data (use your RetailPulse Postgres/Snowflake tables), then check your execution plan. If you can't solve it in 15 minutes, mark it and return the next day.

Assume these tables unless stated otherwise:

```
customers(customer_id, name, email, city, country, signup_date, segment)
products(product_id, sku, name, category_id, brand, cost, list_price)
categories(category_id, name, parent_category_id)
stores(store_id, name, region, city, opened_date)
orders(order_id, customer_id, store_id, channel, order_ts, status, total_amount)
order_items(order_item_id, order_id, product_id, qty, unit_price, discount_amt)
inventory_daily(snapshot_date, store_id, product_id, on_hand, on_order)
shipments(shipment_id, order_id, supplier_id, created_ts, shipped_ts, delivered_ts, promised_ts)
suppliers(supplier_id, name, lead_time_days, tier)
clickstream(event_id, user_id, session_id, event_ts, event_type, product_id, page_url)
reviews(review_id, product_id, customer_id, rating, review_ts, review_text)
employees(emp_id, name, manager_id, dept_id, salary, hire_date)
logins(user_id, login_date)
prices(product_id, price, valid_from, valid_to)
```

---

## Section 1 — Fundamentals & joins (warm-up)

1. Return customers who have never placed an order — write it three ways (`LEFT JOIN ... IS NULL`, `NOT IN`, `NOT EXISTS`). Which is safest and why?
2. Find products that appear in `products` but never in `order_items`.
3. Total revenue per category, including categories with zero revenue.
4. For each store, the number of orders and distinct customers in the last 30 days.
5. List order IDs that have more than 5 line items.
6. Find customers who ordered from **every** channel (relational division).
7. Find products ordered by **both** customer A and customer B, but not by customer C.
8. Return all pairs of products frequently bought together in the same order (basket affinity), ordered by frequency.
9. Return the number of orders per day, including days with zero orders (use a date spine).
10. Explain the row-count difference between `INNER JOIN`, `LEFT JOIN`, `CROSS JOIN` on `orders` and `order_items` and demonstrate a fan-out bug caused by joining before aggregating.
11. Compute total revenue per order without double-counting when joining `orders` (header) to `order_items` (lines) and to `shipments` (multiple per order).
12. Find duplicate emails in `customers` and return only the duplicates with their counts.
13. Return the second-most-recent order per customer.
14. Show the difference between `UNION` and `UNION ALL` on a query that must not lose duplicate rows — when would using `UNION` be a silent bug?
15. Given a nullable `discount_amt`, compute net revenue safely and explain what happens with `NULL` arithmetic and in `SUM`, `COUNT(*)` vs `COUNT(col)`, and `AVG`.

## Section 2 — Aggregation & grouping

16. Revenue by region and channel with a grand total and subtotals (`GROUPING SETS` / `ROLLUP` / `CUBE`).
17. For each category, the product with the highest revenue.
18. Average order value per customer segment, excluding cancelled orders.
19. Percentage contribution of each category to total revenue.
20. Count of orders per customer bucketed into 1, 2–5, 6–10, 10+.
21. For each store, the share of revenue coming from its top 3 products.
22. Median order value per store (do it without a `MEDIAN` function too).
23. 90th percentile delivery time per supplier.
24. Compute a weighted average selling price per product (weighted by quantity).
25. Find categories where average rating dropped more than 0.5 between this quarter and last.
26. Return `HAVING` vs `WHERE` semantics with a query where swapping them changes the result.
27. Count distinct users per day and 7-day rolling distinct users — why is the rolling distinct hard, and how would you approximate it at scale (HLL)?

## Section 3 — Window functions (highest yield — master this section)

28. Top 3 products by revenue within each category.
29. Rank customers by lifetime spend; show the difference between `ROW_NUMBER`, `RANK`, `DENSE_RANK` on tied values.
30. Running total of daily revenue per store.
31. 7-day moving average of daily orders per store.
32. Month-over-month revenue growth percentage.
33. Year-over-year comparison for the same calendar day.
34. For each order, the number of days since the customer's previous order.
35. First and last purchase date per customer in a single pass.
36. Percentage of each customer's spend relative to their segment's total.
37. Deduplicate `orders` keeping only the latest record per `order_id` by `updated_at`, breaking ties by ingest time.
38. For each product, the price at the time of each order using the SCD2 `prices` table.
39. Compute a cumulative distribution of order values (`CUME_DIST`, `NTILE(10)` deciles).
40. Identify the top 10% of customers by spend using `NTILE` and separately using a percentile function — do they agree? Why not always?
41. For each store, find days where revenue exceeded the trailing 30-day average by more than 2 standard deviations.
42. Compute the gap in days between consecutive logins per user, and the maximum gap.
43. Fill forward the last non-null `on_hand` value per store/product across a date spine (LOCF).
44. For each order, show the previous and next order amounts for the same customer in one query.
45. Explain and demonstrate every window frame clause: `ROWS BETWEEN`, `RANGE BETWEEN`, `GROUPS BETWEEN`, `UNBOUNDED PRECEDING`, `CURRENT ROW`. Give a query where `ROWS` and `RANGE` give different answers.
46. Rewrite a self-join-based "previous row" query as a window function and compare execution plans.
47. Compute the running balance of inventory given daily receipts and sales.
48. For each customer, the product category they purchased most often (mode), with ties broken deterministically.

## Section 4 — Gaps, islands & sessionisation

49. Given `logins(user_id, login_date)`, find the longest streak of consecutive daily logins per user.
50. Find all date ranges where a store had zero sales for 3+ consecutive days.
51. Sessionise `clickstream`: a new session starts when the gap since the previous event exceeds 30 minutes. Return session_id, start, end, event count.
52. Given a table of machine status changes, collapse consecutive identical statuses into ranges (start_ts, end_ts, status).
53. Find overlapping promotion date ranges for the same product.
54. Merge overlapping intervals into non-overlapping ranges.
55. Given driver GPS pings, find continuous "moving" segments where speed > 0 for at least 5 minutes.
56. Find the first event of each type per session, and the funnel drop-off between `view → add_to_cart → checkout → purchase`.
57. Given `shipments`, find the longest period during which a supplier had no on-time delivery.

## Section 5 — Time series, cohorts & retention

58. Monthly cohort retention: for customers grouped by signup month, what % are active in month 1, 2, 3...?
59. Compute customer churn: customers active last month but not this month.
60. Rolling 28-day active users per day.
61. Compute time-to-second-purchase distribution per acquisition channel.
62. Build a daily revenue table with a date spine so missing days show as 0, then compute WoW change.
63. Given events in UTC and stores in multiple timezones, compute revenue by *local* store day. Handle DST.
64. Find products whose sales are seasonal — highest month's sales more than 3x the lowest month's.
65. Compute a 12-month trailing revenue per customer as of any given date.
66. Given `prices(valid_from, valid_to)`, detect any gaps or overlaps in the validity ranges (a data quality test).

## Section 6 — Dimensional modelling in SQL / SCD

67. Write the SQL that converts a daily full snapshot of `customers` into an SCD Type 2 table with `valid_from`, `valid_to`, `is_current`.
68. Write the `MERGE` that applies today's changes to an existing SCD2 table (close the old version, insert the new one). Why can't a single `MERGE` do both in most engines, and what's the workaround?
69. Convert an SCD2 table back into a "point-in-time as of date X" view.
70. Given a fact table and an SCD2 dimension, join to the dimension version valid at the fact's event time.
71. Detect and fix a broken SCD2 table: overlapping validity ranges, more than one `is_current` per key, gaps between versions.
72. Write a query implementing SCD Type 3 (previous value column) and explain when you'd use it over Type 2.
73. Generate surrogate keys for a dimension and handle the "Unknown" (-1) member for late-arriving dimensions.
74. Given a fact table with orphan foreign keys, write a referential integrity test that returns the offending rows.
75. Build a `dim_date` table in pure SQL including fiscal quarter, ISO week, holiday flag, and `is_last_day_of_month`.
76. Write a query that detects late-arriving facts (event date much earlier than ingest date) and quantifies the impact per day.
77. Design and write the SQL for a "current snapshot" mart from an accumulating snapshot fact (`shipments`), showing average duration at each stage.

## Section 7 — Data quality & reconciliation

78. Write a query that returns the row count, null count and distinct count for every column of a table (generate it dynamically if your engine allows).
79. Detect a volume anomaly: today's row count deviates more than 30% from the trailing 7-day median.
80. Detect a schema drift event given a metadata table of observed columns per load.
81. Reconcile `SUM(total_amount)` in the warehouse fact against the source system total for the same window and return the variance.
82. Find duplicate business keys that should be unique, and show which columns differ between the duplicates.
83. Find rows where `delivered_ts < shipped_ts` or `shipped_ts < created_ts` (impossible sequences).
84. Detect a "silent truncation": a text column where values are exactly the max length far more often than expected.
85. Detect frozen data: a column whose distinct-value count dropped to 1 today.
86. Write a freshness check: max `event_ts` per source table vs current time, flagged against per-source SLA thresholds.
87. Given two tables that should be identical after a migration, return all differing rows in both directions using set operations.

## Section 8 — Hard / classic product-company problems

88. Find the median salary per department without using a median function.
89. Find the Nth highest salary per department, handling ties and departments with fewer than N employees.
90. Employees earning more than their manager.
91. Build the full management hierarchy from `employees(emp_id, manager_id)` with a recursive CTE, returning each employee's level and full path.
92. Given the category hierarchy in `categories(parent_category_id)`, roll revenue up to every ancestor level.
93. Find the "flight/trip chain": given legs `(from, to, ts)`, reconstruct complete journeys per traveller.
94. Given a table of tournament matches, compute each player's win streak.
95. Pivot monthly revenue into 12 columns without a `PIVOT` function; then do it with one.
96. Unpivot a wide table into long format.
97. Given two tables of intervals (promotions and price changes), compute the effective price on every day in the intersection.
98. Find the top N products per store per month, where N varies by store (join to a config table).
99. Compute a "second purchase within 30 days" conversion rate per acquisition cohort.
100. Given clickstream, compute the last-touch and first-touch attribution revenue per marketing channel.
101. Compute the Jaccard similarity between customers based on the product sets they purchased.
102. Deduplicate near-duplicate customer records (fuzzy: same email domain + same phone last 6 digits + name similarity).
103. Given a fact table with 5 billion rows, write a query that samples 1% deterministically and repeatably.
104. Given `inventory_daily` and `order_items`, find SKUs that stocked out (on_hand = 0) while having demand the same day, per store.
105. Compute supplier on-time delivery rate, weighted by order value, per month, with a 3-month rolling trend.
106. Compute the "shelf life" of a promotion: revenue lift vs the 4 weeks before the promo, per product.
107. Given a fraud rule table (`rule_id, condition_sql`), describe how you'd apply rules dynamically — and write the query for one rule: same customer, 3+ orders within 10 minutes from different cities.
108. Find the shortest path between two categories in a hierarchy using recursive SQL.
109. Given events with an `event_id` that may repeat, write an idempotent insert that never creates a duplicate, in Postgres and in Snowflake.
110. Compute a running de-duplicated count of unique customers by day (cumulative distinct) — first exactly, then approximately at scale.

## Section 9 — Performance & optimisation (be ready to whiteboard the plan, not just the query)

111. You have a query joining a 2-billion-row fact to a 50-row dimension and it's slow. Walk through diagnosis and fix.
112. Rewrite a correlated subquery as a join or window function and explain the plan change.
113. A `WHERE date_trunc('month', order_ts) = '2024-01-01'` query isn't using the partition. Fix it and explain why.
114. Explain when an index helps and when it hurts; when a covering index matters; why indexes are largely irrelevant in Snowflake/BigQuery and what replaces them.
115. Explain a "fan-out then aggregate" bug and how to restructure with pre-aggregation or `EXISTS`.
116. `SELECT DISTINCT` vs `GROUP BY` vs window `ROW_NUMBER` for dedupe — compare cost on a large table.
117. Explain what `EXPLAIN ANALYZE` output tells you in Postgres: seq scan vs index scan, nested loop vs hash vs merge join, row estimate vs actual.
118. Read a Snowflake Query Profile: what does "Bytes spilled to remote storage" mean, and how do you fix it?
119. When would you use a materialized view vs a dbt incremental table vs a result cache?
120. Design a clustering key for a 10 TB fact table queried by date and store — justify the column order.
121. You must delete 500 million rows from a 5 TB table. What's your approach in Postgres, in Snowflake, and in Delta Lake?
122. Explain how you'd make an expensive daily aggregate incremental, and what happens when late data arrives.
123. Give three ways to reduce Snowflake credit consumption on a dbt project without changing the data model.
124. A query is fast on 1 day of data and times out on 90 days. List every possible reason.
125. Explain skew in a SQL join and how you'd detect it from the plan and from the data.

## Section 10 — Engine-specific / trivia they actually ask

126. Difference between `QUALIFY`, `HAVING`, and `WHERE` (Snowflake/BigQuery).
127. `LATERAL FLATTEN` on a `VARIANT` column: parse a nested JSON array of order items into rows.
128. Snowflake: explain zero-copy clone, time travel, and how you'd use them for a safe production deployment.
129. Snowflake: `STREAM` + `TASK` to implement incremental processing — write the outline.
130. Delta/Spark SQL: `MERGE INTO` with `WHEN MATCHED AND ... THEN UPDATE`, `WHEN NOT MATCHED BY SOURCE THEN DELETE` — write an idempotent upsert.
131. Spark SQL: `CACHE TABLE` vs a temp view vs a Delta table — when does each make sense?
132. Write the same top-N-per-group query in Postgres, Snowflake, and Spark SQL, using each engine's most idiomatic feature.
133. Explain transaction isolation levels and give a data-pipeline scenario where READ COMMITTED causes a wrong result.
134. Explain how you'd read a consistent snapshot from an OLTP source while it's being written to.
135. What does `ANALYZE` / statistics collection do, and what breaks when stats are stale?
