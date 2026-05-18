Act as an expert Data Engineer specializing in Databricks, Delta Lake, and the Medallion Architecture.

I need you to write a **Databricks notebook** (not a .py file) that implements a Medallion Architecture using Unity Catalog. The notebook will run on **Databricks Serverless compute** as a `notebook_task` in a Job.

### Environment & Configuration
- Catalog: "claudecatalog" – create if not exists using SQL.
- Schema: "airport_analytics" – create if not exists.
- Storage: Delta Lake managed tables.
- Include `CREATE CATALOG IF NOT EXISTS` and `CREATE SCHEMA IF NOT EXISTS` at the start.

### Data Sources (CSV from GitHub)
Fetch these three URLs. Use any reliable method: `spark.read` with a temporary view, or `requests` + pandas + `spark.createDataFrame`. If one URL fails, log the error but continue processing the others.

1. Airports: https://raw.githubusercontent.com/Maha-Jr10/Claude_X_Databricks/refs/heads/main/artifacts/data/airports.csv
2. Passengers: same repo /passengers.csv
3. Bookings: same repo /bookings.csv

### Architectural Requirements (same as before)
- Bronze: raw + `ingestion_timestamp`
- Silver: clean types, drop duplicates on IDs, filter nulls/amount>0
- Gold: join bookings + passengers + airports, aggregate by airport with metrics

### Output Format
**Produce the complete notebook code with Databricks cell separators (`# COMMAND ----------` and `%md` for markdown cells).** The notebook should be self-contained and idempotent – can be re-run without errors.

### Additional Instructions to Avoid Past Issues
- Do not assume the catalog or schema exists – create them.
- Do not rely on classic clusters or `spark_python_task` reading volume files – this notebook will be imported as a notebook object and run as `notebook_task` on serverless.
- Use `spark.sql` for DDL, and `spark.table` for reads.
- At the end, print row counts for all tables as validation.