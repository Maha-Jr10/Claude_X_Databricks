# Databricks notebook source
# MAGIC %md
# MAGIC # Airport Analytics — Medallion Architecture Pipeline
# MAGIC **Bronze → Silver → Gold** using Unity Catalog
# MAGIC
# MAGIC | Layer  | Tables |
# MAGIC |--------|--------|
# MAGIC | Bronze | `bronze_airports`, `bronze_passengers`, `bronze_bookings` |
# MAGIC | Silver | `silver_airports`, `silver_passengers`, `silver_bookings` |
# MAGIC | Gold   | `gold_passenger_traffic_analytics` |

# COMMAND ----------
# MAGIC %md ## 0 · Configuration

# COMMAND ----------

CATALOG = "claudecatalog"
SCHEMA  = "airport_analytics"

AIRPORTS_URL   = "https://raw.githubusercontent.com/Maha-Jr10/Claude_X_Databricks/refs/heads/main/airports.csv"
PASSENGERS_URL = "https://raw.githubusercontent.com/Maha-Jr10/Claude_X_Databricks/refs/heads/main/passengers.csv"
BOOKINGS_URL   = "https://raw.githubusercontent.com/Maha-Jr10/Claude_X_Databricks/refs/heads/main/bookings.csv"

# COMMAND ----------
# MAGIC %md ## 1 · Imports & Bootstrap

# COMMAND ----------

import io
import requests
import pandas as pd

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType, DoubleType, DateType

# Create catalog/schema if they don't already exist
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {CATALOG}.{SCHEMA}")

print(f"Using catalog: {CATALOG}  |  schema: {SCHEMA}")

# COMMAND ----------
# MAGIC %md ## 2 · Helper — HTTP → Spark DataFrame

# COMMAND ----------

def fetch_csv_as_spark(url: str, dataset_name: str) -> DataFrame:
    """
    Downloads a CSV from an HTTP URL via the driver node and returns a Spark DataFrame.
    Using requests + pandas avoids the need for external Spark connectors and works
    reliably on any Databricks runtime with internet access.
    """
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
    except requests.exceptions.RequestException as exc:
        raise RuntimeError(
            f"[{dataset_name}] HTTP fetch failed for {url!r}: {exc}"
        ) from exc

    pandas_df = pd.read_csv(io.StringIO(response.text))
    # Strip leading/trailing whitespace from column names defensively
    pandas_df.columns = pandas_df.columns.str.strip()

    spark_df = spark.createDataFrame(pandas_df)
    print(
        f"[{dataset_name}] fetched {spark_df.count():,} rows  |  "
        f"columns: {spark_df.columns}"
    )
    return spark_df


def save_delta(df: DataFrame, table: str, mode: str = "overwrite") -> None:
    """Writes df to a fully-qualified Delta table and prints row count."""
    (
        df.write
        .format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    count = spark.table(table).count()
    print(f"  ✓ {table}  →  {count:,} rows written")

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 3 · BRONZE LAYER — Raw Ingestion
# MAGIC Ingest CSV files exactly as-is and append an `ingestion_timestamp` metadata column.

# COMMAND ----------

# ── Bronze: Airports ───────────────────────────────────────────────────────────
airports_raw = fetch_csv_as_spark(AIRPORTS_URL, "airports")

bronze_airports = airports_raw.withColumn(
    "ingestion_timestamp", F.current_timestamp()
)

save_delta(bronze_airports, f"{CATALOG}.{SCHEMA}.bronze_airports")
bronze_airports.printSchema()

# COMMAND ----------

# ── Bronze: Passengers ─────────────────────────────────────────────────────────
passengers_raw = fetch_csv_as_spark(PASSENGERS_URL, "passengers")

bronze_passengers = passengers_raw.withColumn(
    "ingestion_timestamp", F.current_timestamp()
)

save_delta(bronze_passengers, f"{CATALOG}.{SCHEMA}.bronze_passengers")
bronze_passengers.printSchema()

# COMMAND ----------

# ── Bronze: Bookings ───────────────────────────────────────────────────────────
bookings_raw = fetch_csv_as_spark(BOOKINGS_URL, "bookings")

bronze_bookings = bookings_raw.withColumn(
    "ingestion_timestamp", F.current_timestamp()
)

save_delta(bronze_bookings, f"{CATALOG}.{SCHEMA}.bronze_bookings")
bronze_bookings.printSchema()

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 4 · SILVER LAYER — Cleaned & Conformed
# MAGIC * Enforce correct data types (IDs as STRING, amount as DOUBLE, booking_date as DATE)
# MAGIC * Drop duplicates keyed on natural primary keys
# MAGIC * Filter out rows with null primary keys or null amounts

# COMMAND ----------

# ── Silver: Airports ───────────────────────────────────────────────────────────
silver_airports = (
    spark.table(f"{CATALOG}.{SCHEMA}.bronze_airports")
    .select(
        F.col("airport_id").cast(StringType()),
        F.col("airport_name").cast(StringType()),
        F.col("city").cast(StringType()),
        F.col("country").cast(StringType()),
        F.col("ingestion_timestamp"),
    )
    .filter(F.col("airport_id").isNotNull())
    .dropDuplicates(["airport_id"])
)

save_delta(silver_airports, f"{CATALOG}.{SCHEMA}.silver_airports")

# COMMAND ----------

# ── Silver: Passengers ─────────────────────────────────────────────────────────
silver_passengers = (
    spark.table(f"{CATALOG}.{SCHEMA}.bronze_passengers")
    .select(
        F.col("passenger_id").cast(StringType()),
        F.col("name").cast(StringType()),
        F.col("gender").cast(StringType()),
        F.col("nationality").cast(StringType()),
        F.col("ingestion_timestamp"),
    )
    .filter(F.col("passenger_id").isNotNull())
    .dropDuplicates(["passenger_id"])
)

save_delta(silver_passengers, f"{CATALOG}.{SCHEMA}.silver_passengers")

# COMMAND ----------

# ── Silver: Bookings ───────────────────────────────────────────────────────────
silver_bookings = (
    spark.table(f"{CATALOG}.{SCHEMA}.bronze_bookings")
    .select(
        F.col("booking_id").cast(StringType()),
        F.col("passenger_id").cast(StringType()),
        F.col("flight_id").cast(StringType()),
        F.col("airport_id").cast(StringType()),
        F.col("amount").cast(DoubleType()),
        F.to_date(F.col("booking_date"), "yyyy-MM-dd").alias("booking_date"),
        F.col("ingestion_timestamp"),
    )
    .filter(
        F.col("booking_id").isNotNull()
        & F.col("passenger_id").isNotNull()
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
    )
    .dropDuplicates(["booking_id"])
)

save_delta(silver_bookings, f"{CATALOG}.{SCHEMA}.silver_bookings")

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 5 · GOLD LAYER — Business Aggregations
# MAGIC Join bookings → passengers → airports to produce a single analytical table
# MAGIC with traffic and revenue metrics grouped by airport.

# COMMAND ----------

bookings_s   = spark.table(f"{CATALOG}.{SCHEMA}.silver_bookings")
passengers_s = spark.table(f"{CATALOG}.{SCHEMA}.silver_passengers")
airports_s   = spark.table(f"{CATALOG}.{SCHEMA}.silver_airports")

# Enrich each booking with passenger demographics and airport metadata
enriched = (
    bookings_s
    # passenger info
    .join(
        passengers_s.select("passenger_id", "name", "gender", "nationality"),
        on="passenger_id",
        how="left",
    )
    # airport info
    .join(
        airports_s.select("airport_id", "airport_name", "city", "country"),
        on="airport_id",
        how="left",
    )
)

# Aggregate at airport-level for the gold analytical table
gold_traffic = (
    enriched
    .groupBy("airport_id", "airport_name", "city", "country")
    .agg(
        F.count("booking_id").alias("total_bookings"),
        F.countDistinct("passenger_id").alias("unique_passengers"),
        F.round(F.sum("amount"), 2).alias("total_revenue"),
        F.round(F.avg("amount"), 2).alias("avg_ticket_price"),
        F.round(F.min("amount"), 2).alias("min_ticket_price"),
        F.round(F.max("amount"), 2).alias("max_ticket_price"),
        F.min("booking_date").alias("first_booking_date"),
        F.max("booking_date").alias("last_booking_date"),
    )
    .withColumn(
        "revenue_per_passenger",
        F.round(F.col("total_revenue") / F.col("unique_passengers"), 2),
    )
    .orderBy(F.desc("total_revenue"))
)

save_delta(gold_traffic, f"{CATALOG}.{SCHEMA}.gold_passenger_traffic_analytics")
gold_traffic.show(20, truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 6 · Validation — Row counts across all layers

# COMMAND ----------

layers = {
    "Bronze": ["bronze_airports", "bronze_passengers", "bronze_bookings"],
    "Silver": ["silver_airports", "silver_passengers", "silver_bookings"],
    "Gold":   ["gold_passenger_traffic_analytics"],
}

for layer, tables in layers.items():
    print(f"\n{'─'*40}")
    print(f"  {layer} Layer")
    print(f"{'─'*40}")
    for tbl in tables:
        fqn = f"{CATALOG}.{SCHEMA}.{tbl}"
        cnt = spark.table(fqn).count()
        print(f"  {fqn:<60}  {cnt:>6,} rows")

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 7 · Optimisation hints
# MAGIC Uncomment and run once after initial load. Z-ORDER on high-cardinality
# MAGIC join/filter columns reduces data scanned on large tables.

# COMMAND ----------

# -- Silver Bookings: queries frequently filter on booking_date and join on airport_id / passenger_id
# spark.sql(f"OPTIMIZE {CATALOG}.{SCHEMA}.silver_bookings ZORDER BY (booking_date, airport_id)")

# -- Gold table: ordered by total_revenue; Z-ORDER on country for geo-drill queries
# spark.sql(f"OPTIMIZE {CATALOG}.{SCHEMA}.gold_passenger_traffic_analytics ZORDER BY (country)")

# -- Enable auto-optimize on frequently updated tables (if using streaming/incremental loads later)
# spark.sql(f"ALTER TABLE {CATALOG}.{SCHEMA}.silver_bookings SET TBLPROPERTIES ('delta.autoOptimize.optimizeWrite'='true', 'delta.autoOptimize.autoCompact'='true')")

print("Pipeline complete.")
