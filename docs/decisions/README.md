# Architecture Decision Records

One file per significant decision. Write it **when you make the decision**, not before an interview.

Suggested ADRs for this portfolio:
1. Delta Lake vs Apache Iceberg for the table format
2. Medallion layering with a separate landing zone vs bronze-as-landing
3. Spark Structured Streaming vs Flink for FleetSense
4. Log-based CDC (Debezium) vs watermark polling for the OLTP source
5. Snowflake vs Databricks SQL as the serving warehouse
6. Hash surrogate keys vs warehouse identity sequences
7. Star schema marts vs one-big-table for the dashboard
8. Airflow vs Dagster for orchestration
9. Avro on Kafka vs JSON, and the schema compatibility policy
10. Quarantine-and-continue vs fail-fast as the default data quality posture
11. Exactly-once to Delta vs at-least-once to the alerts topic
12. Partitioning + Z-order strategy for the largest fact table
