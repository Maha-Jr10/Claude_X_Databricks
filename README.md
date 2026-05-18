# Airport Analytics — Databricks Medallion Pipeline

This repository contains a Databricks-based Medallion Architecture pipeline for airport analytics, implemented using Databricks CLI and Claude-generated notebook code.

## Project Overview

- `airport_medallion_pipeline.py` / `unified_prompt.md`: The main Medallion pipeline, implemented as a Databricks notebook-style file.
  - Bronze ingest: `bronze_airports`, `bronze_passengers`, `bronze_bookings`
  - Silver clean/conform: `silver_airports`, `silver_passengers`, `silver_bookings`
  - Gold analytics: `gold_passenger_traffic_analytics`

- `airport_medallion_extension.py` / `enhanced.md`: Extension pipeline that builds on the Silver layer.
  - Gold tables: `gold_passenger_loyalty_analytics`, `gold_monthly_trends_analytics`
  - Data quality view: `dq_orphan_bookings`

- `claude_prompt.md`: Prompt context used to generate the notebook implementation.
- `enhanced.md` and `unified_prompt.md`: Additional notebook prompt/workflow content.

## Databricks Resources

This project includes Databricks resources managed with the Databricks CLI:

- Job: `airport-medallion-pipeline`
- Job: `airport-medallion-extension`
- Dashboard: `Airport Analytics Dashboard`

These resources are tracked in `.databricks-resources.json`.

## Architecture

The pipeline uses Unity Catalog objects under:

- Catalog: `claudecatalog`
- Schema: `airport_analytics`

Produced Delta objects:

- Bronze
  - `claudecatalog.airport_analytics.bronze_airports`
  - `claudecatalog.airport_analytics.bronze_passengers`
  - `claudecatalog.airport_analytics.bronze_bookings`

- Silver
  - `claudecatalog.airport_analytics.silver_airports`
  - `claudecatalog.airport_analytics.silver_passengers`
  - `claudecatalog.airport_analytics.silver_bookings`

- Gold
  - `claudecatalog.airport_analytics.gold_passenger_traffic_analytics`
  - `claudecatalog.airport_analytics.gold_passenger_loyalty_analytics`
  - `claudecatalog.airport_analytics.gold_monthly_trends_analytics`

- Data quality view
  - `dq_orphan_bookings` (temporary view created during extension execution)

## Data Sources

The pipeline ingests CSV data from GitHub:

- `airports.csv`
- `passengers.csv`
- `bookings.csv`

The notebook code fetches these URLs at runtime.

## How to Run

### Prerequisites

- Databricks CLI configured and authenticated
- Access to the target Databricks workspace
- Python environment for Databricks CLI if needed

### Run the pipeline

1. Deploy or import the pipeline notebooks into Databricks.
2. Run the `airport-medallion-pipeline` job.
3. Run the `airport-medallion-extension` job.
4. Verify the dashboard once the jobs complete.

> This project was built using the Databricks CLI and Claude-generated notebook code, with no additional deployment automation required in this repository.

## Validation

The notebooks include validation steps that print row counts for Bronze, Silver, and Gold tables during execution.

## Artifacts

Store execution outputs in `artifacts/demo` and input or exported dataset files in `artifacts/data`.

## Notes

- Notebook content is stored as `.md` files representing Databricks notebook sources.
- `.mcp.json` configures the local MCP server environment for Databricks integration.
- `.databricks-resources.json` tracks the deployed Databricks jobs and dashboard.
