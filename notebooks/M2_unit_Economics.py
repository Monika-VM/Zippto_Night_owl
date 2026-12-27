# Databricks notebook source
# ==========================================================
# M2: COMPLETE CITY AND HOUR-BAND PROFITABILITY
# ==========================================================

from pyspark.sql import functions as F

margin_orders = spark.table(
    "workspace.default.zepto_orders_margin"
)

m2_results = (
    margin_orders
    .filter(F.col("since_launch") == True)
    .groupBy("city", "hour_band")
    .agg(
        F.count("*").alias("total_orders"),
        F.round(F.sum("gmv"), 2).alias("total_gmv"),
        F.round(F.sum("discount"), 2).alias("total_discount"),
        F.round(F.sum("refunded_gmv"), 2).alias("total_refunds"),
        F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
        F.round(F.sum("rider_cost_per_order"), 2).alias("rider_cost"),
        F.round(F.sum("night_store_cost_allocated"), 2).alias("store_cost"),
        F.round(F.sum("contribution_margin"), 2).alias("total_margin"),
        F.round(F.avg("contribution_margin"), 2).alias("margin_per_order")
    )
    .orderBy("city", "hour_band")
)

display(m2_results)

# COMMAND ----------

# ==========================================================
# M2: VERIFY NIGHT-STORE FIXED COSTS
# ==========================================================

stores = spark.read.csv(
    "/Volumes/manu2/default/zipto_data/.csv/stores.csv",
    header=True,
    inferSchema=True
)

enabled_stores = stores.filter(
    F.lower(F.col("night_enabled").cast("string")) == "true"
)

enabled_count = enabled_stores.select("store_id").distinct().count()

nights = 56
cost_per_store_night = 2300

expected_store_cost = (
    enabled_count * nights * cost_per_store_night
)

actual_store_cost = (
    margin_orders
    .filter(
        (F.col("since_launch") == True) &
        (F.col("hour_band") == "Night")
    )
    .agg(F.sum("night_store_cost_allocated"))
    .first()[0]
)

print("Night-enabled stores:", enabled_count)
print("Nights:", nights)
print("Expected fixed cost:", expected_store_cost)
print("Allocated fixed cost:", actual_store_cost)
print("Difference:", expected_store_cost - actual_store_cost)

# COMMAND ----------

# ==========================================================
# M2: CONTRIBUTION MARGIN RECONCILIATION
# ==========================================================

m2_reconciliation = (
    margin_orders
    .filter(F.col("since_launch") == True)
    .groupBy("hour_band")
    .agg(
        F.count("*").alias("orders"),
        F.sum("net_revenue").alias("net_revenue"),
        F.sum("rider_cost_per_order").alias("rider_cost"),
        F.sum("night_store_cost_allocated").alias("store_cost"),
        F.sum("contribution_margin").alias("total_margin")
    )
    .withColumn(
        "packaging_cost",
        F.col("orders") * F.lit(7.0)
    )
    .withColumn(
        "recalculated_margin",
        F.col("net_revenue")
        - F.col("rider_cost")
        - F.col("packaging_cost")
        - F.col("store_cost")
    )
    .withColumn(
        "difference",
        F.round(
            F.col("total_margin") - F.col("recalculated_margin"),
            2
        )
    )
)

display(m2_reconciliation)