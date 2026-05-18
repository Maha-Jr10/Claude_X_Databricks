Act as an expert Databricks Data Engineer.

We already have a working Medallion pipeline (Bronze → Silver → Gold) with these tables in Unity Catalog:
- Catalog: claudecatalog.airport_analytics
- Bronze tables: bronze_airports, bronze_passengers, bronze_bookings
- Silver tables: silver_airports, silver_passengers, silver_bookings
- Gold table: gold_passenger_traffic_analytics (aggregated by airport)

Now I need you to extend this pipeline by adding **two new Gold tables** and **one data quality view** using the existing Silver tables.

### New Requirements

1. **Gold Table: passenger_loyalty_analytics**
   - From silver_bookings and silver_passengers, compute per passenger:
     - total_bookings, total_revenue, avg_ticket_price, first_booking_date, last_booking_date
     - loyalty_tier based on total_revenue:
       - 'Platinum' if revenue > 5000
       - 'Gold' if revenue between 2000 and 5000
       - 'Silver' if revenue between 500 and 2000
       - 'Bronze' otherwise
   - Include passenger name, nationality, gender.
   - Table name: gold_passenger_loyalty_analytics

2. **Gold Table: monthly_trends_analytics**
   - From silver_bookings + silver_airports, aggregate by year_month (extract from booking_date) and airport country.
   - Metrics: total_bookings, total_revenue, avg_ticket_price, passenger_count (unique passengers)
   - Table name: gold_monthly_trends_analytics

3. **Data Quality View: orphan_check**
   - Create a TEMPORARY VIEW (not a table) named `dq_orphan_bookings` that lists any booking rows where:
     - passenger_id does not exist in silver_passengers
     - OR airport_id does not exist in silver_airports
   - Include booking_id, passenger_id, airport_id, and a column `missing_reason` ('missing_passenger' or 'missing_airport').

### Code Requirements
- Use 3‑level namespace: claudecatalog.airport_analytics.table_name
- Write the code as a Databricks notebook with cells separated by `# COMMAND ----------` and markdown cells with `%md`.
- Include validation counts (row counts for each new table).
- Use Delta format, overwrite mode.

### Output
Provide the complete notebook code. Assume all Silver tables already exist and are up‑to‑date.