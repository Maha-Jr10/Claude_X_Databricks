Act as an expert Databricks Data Engineer.

Build a complete Medallion Architecture pipeline on Databricks Serverless, including Bronze/Silver/Gold tables, two additional analytical Gold tables, a data quality view, and a published dashboard.

All code must be a Databricks notebook (not a .py file) that runs as a `notebook_task` in a Job.

---

## Part 1: Environment & Data Sources

### Configuration
- Catalog: `claudecatalog` – create if not exists using SQL.
- Schema: `airport_analytics` – create if not exists.
- Storage: Delta Lake managed tables.
- Include `CREATE CATALOG IF NOT EXISTS` and `CREATE SCHEMA IF NOT EXISTS` at the start.

### Data Sources (CSV from GitHub)
Fetch these three URLs. Use any reliable method (e.g., `requests` + pandas + `spark.createDataFrame`). If one URL fails, log the error but continue processing the others.

1. Airports: `https://raw.githubusercontent.com/Maha-Jr10/Claude_X_Databricks/refs/heads/main/artifacts/data/airports.csv`
2. Passengers: same repo `/passengers.csv`
3. Bookings: same repo `/bookings.csv`

---

## Part 2: Bronze Layer (Raw Ingestion)
- Ingest each CSV exactly as‑is.
- Add an `ingestion_timestamp` column (current timestamp).
- Write to Delta tables: `bronze_airports`, `bronze_passengers`, `bronze_bookings`.

## Part 3: Silver Layer (Cleaned & Conformed)
- Read from Bronze tables.
- Cast IDs to STRING, amount to DOUBLE, booking_date to DATE.
- Drop duplicates on primary keys (`airport_id`, `passenger_id`, `booking_id`).
- Filter out rows with null primary keys and, for bookings, `amount > 0`.
- Write to Delta tables: `silver_airports`, `silver_passengers`, `silver_bookings`.

## Part 4: Gold Layer – Initial Business Aggregation
- Join `silver_bookings` with `silver_passengers` and `silver_airports`.
- Aggregate by airport (`airport_id`, `airport_name`, `city`, `country`).
- Metrics: total_bookings, unique_passengers, total_revenue, avg_ticket_price, min/max ticket price, first/last booking date, revenue_per_passenger.
- Write to Delta table: `gold_passenger_traffic_analytics`.

## Part 5: Gold Layer – Passenger Loyalty Analytics
- From `silver_bookings` and `silver_passengers`, compute per passenger:
  - total_bookings, total_revenue, avg_ticket_price, first_booking_date, last_booking_date
  - loyalty_tier based on total_revenue:
    - `'Platinum'` if revenue > 5000
    - `'Gold'` if revenue between 2000 and 5000
    - `'Silver'` if revenue between 500 and 2000
    - `'Bronze'` otherwise
- Include passenger name, nationality, gender.
- Write to Delta table: `gold_passenger_loyalty_analytics`.

## Part 6: Gold Layer – Monthly Trends Analytics
- From `silver_bookings` and `silver_airports`, aggregate by `year_month` (extracted from booking_date) and airport `country`.
- Metrics: total_bookings, total_revenue, avg_ticket_price, passenger_count (unique passengers).
- Write to Delta table: `gold_monthly_trends_analytics`.

## Part 7: Data Quality View
- Create a **temporary view** (not a table) named `dq_orphan_bookings`.
- List any booking rows where:
  - `passenger_id` does not exist in `silver_passengers`, OR
  - `airport_id` does not exist in `silver_airports`.
- Include `booking_id`, `passenger_id`, `airport_id`, and a column `missing_reason` (`'missing_passenger'` or `'missing_airport'`).

## Part 8: Dashboard (Databricks SQL)
After all tables are created, build and publish a Databricks SQL dashboard with the following pages and visualizations.

### Datasets (queries to define as datasets)
1. **Overall KPIs** – total bookings, total passengers, total revenue, avg ticket price from `silver_bookings`.
2. **Monthly Trends** – from `gold_monthly_trends_analytics`: year_month, total_bookings, total_revenue, passenger_count.
3. **Loyalty Tiers** – from `gold_passenger_loyalty_analytics`: loyalty_tier, passenger count, tier revenue.
4. **Gender Split** – from `gold_passenger_loyalty_analytics`: gender, passenger count, revenue.
5. **Top 10 Airports** – from `gold_passenger_traffic_analytics`: airport_name, country, total_bookings, unique_passengers, total_revenue, avg_ticket_price – ordered by revenue DESC, limit 10.
6. **All Airports** – full table of all 50 airports with metrics.
7. **Top Passengers** – from `gold_passenger_loyalty_analytics`: passenger_id, name, gender, nationality, loyalty_tier, total_bookings, total_revenue, avg_ticket_price – order by revenue DESC, limit 20.

### Dashboard Pages
- **Page 1: Overview**
  - Title & subtitle.
  - KPI counters: Total Bookings, Total Revenue, Avg Ticket Price.
  - Bar charts: Monthly Bookings, Monthly Revenue.
  - Bar chart: Passengers per Loyalty Tier.
  - Pie chart: Gender Distribution.
- **Page 2: Airport Performance**
  - Title & subtitle.
  - Bar chart: Top 10 Airports by Revenue.
  - Table: All airports (ID, name, city, country, bookings, passengers, revenue, avg price, revenue per passenger).
- **Page 3: Passenger Loyalty**
  - Title & subtitle.
  - Two bar charts: Passengers per Tier, Revenue per Tier.
  - Table: Top 20 Passengers by Revenue (ID, name, gender, nationality, tier, bookings, revenue, avg price).

### Dashboard Deployment
- Use the Databricks SQL dashboard API or the `manage_dashboard` tool to create/publish the dashboard.
- Dashboard name: `Airport Analytics Dashboard`
- Parent path: `/Workspace/Users/<your-email>/`
- Use an existing SQL warehouse (the default serverless warehouse).

---

## Output Format
Produce a **single Databricks notebook** that contains all of the above (Parts 1–7) **plus** the dashboard creation code (Part 8) as the final cell. The notebook must:
- Use cell separators: `# COMMAND ----------` and markdown cells with `%md`.
- Be self‑contained and idempotent (can be re‑run without errors).
- Include validation prints (row counts for all tables, and a link to the published dashboard).

Assume the Silver tables are not pre‑existing – build everything from scratch. The notebook must handle missing catalog/schema, create them, and run end‑to‑end.

Provide the complete notebook code.