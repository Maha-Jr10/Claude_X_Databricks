# Databricks notebook source
# MAGIC %md
# MAGIC # Airport Analytics — Pipeline Extension
# MAGIC Adds two new Gold tables and a Data Quality view on top of the existing Silver layer.
# MAGIC
# MAGIC | Output | Type | Description |
# MAGIC |--------|------|-------------|
# MAGIC | `gold_passenger_loyalty_analytics` | Delta table | Per-passenger spend + loyalty tier |
# MAGIC | `gold_monthly_trends_analytics`     | Delta table | Monthly booking trends by country |
# MAGIC | `dq_orphan_bookings`                | Temp view   | Bookings with broken FK references |

# COMMAND ----------
# MAGIC %md ## 0 · Configuration & Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

CATALOG = "claudecatalog"
SCHEMA  = "airport_analytics"
NS      = f"{CATALOG}.{SCHEMA}"

def save_delta(df, table: str) -> int:
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )
    n = spark.table(table).count()
    print(f"  ✓ {table}  →  {n:,} rows")
    return n

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 1 · Load Silver Tables

# COMMAND ----------

silver_bookings   = spark.table(f"{NS}.silver_bookings")
silver_passengers = spark.table(f"{NS}.silver_passengers")
silver_airports   = spark.table(f"{NS}.silver_airports")

print("Silver row counts:")
print(f"  silver_bookings   : {silver_bookings.count():,}")
print(f"  silver_passengers : {silver_passengers.count():,}")
print(f"  silver_airports   : {silver_airports.count():,}")

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 2 · Gold — Passenger Loyalty Analytics
# MAGIC Per-passenger revenue aggregation with a four-tier loyalty classification.

# COMMAND ----------

loyalty_raw = (
    silver_bookings
    .join(
        silver_passengers.select(
            "passenger_id", "name", "gender", "nationality"
        ),
        on="passenger_id",
        how="inner",
    )
    .groupBy("passenger_id", "name", "gender", "nationality")
    .agg(
        F.count("booking_id").alias("total_bookings"),
        F.round(F.sum("amount"),  2).alias("total_revenue"),
        F.round(F.avg("amount"),  2).alias("avg_ticket_price"),
        F.round(F.min("amount"),  2).alias("min_ticket_price"),
        F.round(F.max("amount"),  2).alias("max_ticket_price"),
        F.min("booking_date").alias("first_booking_date"),
        F.max("booking_date").alias("last_booking_date"),
    )
)

gold_loyalty = loyalty_raw.withColumn(
    "loyalty_tier",
    F.when(F.col("total_revenue") > 5000,                              "Platinum")
     .when((F.col("total_revenue") >= 2000) & (F.col("total_revenue") <= 5000), "Gold")
     .when((F.col("total_revenue") >= 500)  & (F.col("total_revenue") < 2000),  "Silver")
     .otherwise("Bronze"),
).orderBy(F.desc("total_revenue"))

save_delta(gold_loyalty, f"{NS}.gold_passenger_loyalty_analytics")

# COMMAND ----------
# MAGIC %md ### Loyalty tier distribution

# COMMAND ----------

spark.table(f"{NS}.gold_passenger_loyalty_analytics") \
    .groupBy("loyalty_tier") \
    .agg(
        F.count("*").alias("passengers"),
        F.round(F.sum("total_revenue"), 2).alias("tier_revenue"),
    ) \
    .orderBy(
        F.when(F.col("loyalty_tier") == "Platinum", 1)
         .when(F.col("loyalty_tier") == "Gold",     2)
         .when(F.col("loyalty_tier") == "Silver",   3)
         .otherwise(4)
    ) \
    .show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 3 · Gold — Monthly Trends Analytics
# MAGIC Booking volume and revenue aggregated by calendar month and airport country.

# COMMAND ----------

gold_monthly = (
    silver_bookings
    .join(
        silver_airports.select("airport_id", "country"),
        on="airport_id",
        how="left",
    )
    .withColumn(
        "year_month",
        F.date_format(F.col("booking_date"), "yyyy-MM"),
    )
    .groupBy("year_month", "country")
    .agg(
        F.count("booking_id").alias("total_bookings"),
        F.countDistinct("passenger_id").alias("passenger_count"),
        F.round(F.sum("amount"),  2).alias("total_revenue"),
        F.round(F.avg("amount"),  2).alias("avg_ticket_price"),
    )
    .orderBy("year_month", F.desc("total_revenue"))
)

save_delta(gold_monthly, f"{NS}.gold_monthly_trends_analytics")

# COMMAND ----------
# MAGIC %md ### Monthly summary (top months by revenue)

# COMMAND ----------

spark.table(f"{NS}.gold_monthly_trends_analytics") \
    .groupBy("year_month") \
    .agg(
        F.sum("total_bookings").alias("bookings"),
        F.round(F.sum("total_revenue"), 2).alias("revenue"),
        F.countDistinct("country").alias("countries"),
    ) \
    .orderBy("year_month") \
    .show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 4 · Data Quality — Orphan Bookings View
# MAGIC Identifies bookings whose `passenger_id` or `airport_id` has no matching Silver record.

# COMMAND ----------

# Find bookings with no matching passenger
missing_passenger = (
    silver_bookings
    .join(
        silver_passengers.select("passenger_id"),
        on="passenger_id",
        how="left_anti",
    )
    .select(
        F.col("booking_id"),
        F.col("passenger_id"),
        F.col("airport_id"),
        F.lit("missing_passenger").cast(StringType()).alias("missing_reason"),
    )
)

# Find bookings with no matching airport
missing_airport = (
    silver_bookings
    .join(
        silver_airports.select("airport_id"),
        on="airport_id",
        how="left_anti",
    )
    .select(
        F.col("booking_id"),
        F.col("passenger_id"),
        F.col("airport_id"),
        F.lit("missing_airport").cast(StringType()).alias("missing_reason"),
    )
)

# Union both and deduplicate (a booking could have both issues)
orphans = missing_passenger.union(missing_airport).distinct()

orphans.createOrReplaceTempView("dq_orphan_bookings")
print(f"dq_orphan_bookings view created  →  {orphans.count():,} orphan rows detected")

# COMMAND ----------
# MAGIC %md ### Orphan bookings breakdown

# COMMAND ----------

spark.sql("""
    SELECT missing_reason, COUNT(*) AS count
    FROM dq_orphan_bookings
    GROUP BY missing_reason
    ORDER BY missing_reason
""").show()

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## 5 · Validation Summary

# COMMAND ----------

print("\n" + "═" * 60)
print("  EXTENSION PIPELINE — FINAL VALIDATION")
print("═" * 60)

new_tables = [
    "gold_passenger_loyalty_analytics",
    "gold_monthly_trends_analytics",
]

for tbl in new_tables:
    fqn = f"{NS}.{tbl}"
    print(f"  {fqn:<58}  {spark.table(fqn).count():>6,} rows")

orphan_count = spark.sql("SELECT COUNT(*) AS n FROM dq_orphan_bookings").collect()[0]["n"]
print(f"\n  dq_orphan_bookings (temp view){'':<28}  {orphan_count:>6,} rows")
print("\n  Pipeline extension complete.")
