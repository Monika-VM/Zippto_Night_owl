# Databricks notebook source
# /Volumes/manu2/default/zipto_data/.csv/orders.csv

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

orders_raw=spark.read.csv("/Volumes/manu2/default/zipto_data/.csv/orders.csv",header=True)

# COMMAND ----------

total_rows = orders_raw.count()

unique_order_ids = orders_raw.select("order_id").distinct().count()

duplicate_rows = total_rows - unique_order_ids

print("Total Rows:", total_rows)
print("Duplicate Order ID Rows:", duplicate_rows)

# COMMAND ----------

orders_raw.groupBy("is_test").count().show()

# COMMAND ----------

orders_raw.groupBy("city").count().orderBy(
    F.desc("count")
).show(30, truncate=False)

# COMMAND ----------

utc_count = orders_raw.filter(
    F.col("created_at").endswith("Z")
).count()

print("UTC Timestamp Rows:", utc_count)

# COMMAND ----------

from pyspark.sql import functions as F

# Set session timezone to UTC for consistent parsing
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Identify UTC timestamps
orders_clean = orders_raw.withColumn(
    "was_utc",
    F.col("created_at").endswith("Z")
)

# Parse timestamp strings
orders_clean = orders_clean.withColumn(
    "parsed_time",
    F.to_timestamp(
        F.regexp_replace(
            F.substring("created_at", 1, 19),
            "T",
            " "
        ),
        "yyyy-MM-dd HH:mm:ss"
    )
)

# Convert UTC to IST
orders_clean = orders_clean.withColumn(
    "created_at_ist",
    F.when(
        F.col("was_utc"),
        F.from_utc_timestamp(
            "parsed_time",
            "Asia/Kolkata"
        )
    ).otherwise(F.col("parsed_time"))
)

# Display results
orders_clean.select(
    "created_at",
    "was_utc",
    "created_at_ist"
).show(10, truncate=False)

# COMMAND ----------

print(
    "Missing IST timestamps:",
    orders_clean.filter(
        F.col("created_at_ist").isNull()
    ).count()
)

# COMMAND ----------

# Remove extra spaces and convert to lowercase
orders_clean = orders_clean.withColumn(
    "city",
    F.lower(F.trim(F.col("city")))
)

# Standardize city names
orders_clean = orders_clean.withColumn(
    "city",
    F.when(
        F.col("city").isin("bengaluru", "bangalore", "blr"),
        "Bengaluru"
    )
    .when(
        F.col("city").isin("mumbai", "bombay"),
        "Mumbai"
    )
    .when(
        F.col("city").isin("gurugram", "gurgaon"),
        "Gurugram"
    )
    .when(
        F.col("city").isin("hyderabad", "hyd"),
        "Hyderabad"
    )
    .otherwise(F.col("city"))
)

# COMMAND ----------

orders_clean.groupBy("city").count().orderBy("city").show()

#check unique cities
print(
    "Total unique cities:",
    orders_clean.select("city").distinct().count()
)

# COMMAND ----------

# Count test orders
orders_clean.groupBy("is_test").count().show()

# COMMAND ----------

# Keep only real customer orders
orders_clean = orders_clean.filter(
    F.lower(F.trim(F.col("is_test"))) == "false"
)
# Verify remaining rows
print("Rows after removing test orders:", orders_clean.count())

# COMMAND ----------

# Count duplicate order IDs
total_rows = orders_clean.count()

unique_ids = orders_clean.select("order_id").distinct().count()

duplicates = total_rows - unique_ids

print("Total Rows:", total_rows)
print("Unique Order IDs:", unique_ids)
print("Duplicate Rows:", duplicates)

# COMMAND ----------

duplicate_ids = (
    orders_clean
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Order IDs appearing multiple times:", duplicate_ids.count())

display(duplicate_ids.limit(10))

# COMMAND ----------

duplicate_records = orders_clean.join(
    duplicate_ids.select("order_id"),
    on="order_id",
    how="inner"
)

display(
    duplicate_records
    .select(
        "order_id",
        "city",
        "created_at",
        "created_at_ist",
        "source_system",
        "status",
        "gmv"
    )
    .orderBy("order_id")
    .limit(20)
)

# COMMAND ----------

# 
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Prefer records from the app system
orders_ranked = orders_clean.withColumn(
    "source_priority",
    F.when(F.col("source_system") == "app", 1).otherwise(2)
)

# Rank records within each order ID
window_spec = Window.partitionBy("order_id").orderBy(
    "source_priority", "created_at"
)

orders_ranked = orders_ranked.withColumn(
    "row_num",
    F.row_number().over(window_spec)
)

# Keep one record per order ID
orders_dedup = (
    orders_ranked
    .filter(F.col("row_num") == 1)
    .drop("row_num", "source_priority")
)

# Verify results
before = orders_clean.count()
after = orders_dedup.count()

print("Rows before:", before)
print("Rows after:", after)
print("Duplicates removed:", before - after)

remaining_duplicates = (
    after - orders_dedup.select("order_id").distinct().count()
)

print("Remaining duplicate IDs:", remaining_duplicates)


# COMMAND ----------

# ============================================================
# STEP 8: REFUND HANDLING AND NET GMV CALCULATION
# ============================================================

from pyspark.sql import functions as F

# ------------------------------------------------------------
# 1. CHECK ORDER STATUS AFTER DUPLICATE REMOVAL
# ------------------------------------------------------------
print("1. ORDER STATUS AFTER DEDUPLICATION")

orders_dedup.groupBy("status").count().show()


# ------------------------------------------------------------
# 2. IDENTIFY REFUND RECORDS
# ------------------------------------------------------------
print("\n2. IDENTIFYING REFUND RECORDS")

refunds = orders_dedup.filter(
    F.col("status") == "REFUNDED"
)

print("Total unique refund records:", refunds.count())


# ------------------------------------------------------------
# 3. EXTRACT ORIGINAL ORDER ID FROM REFUND ID
# ------------------------------------------------------------
print("\n3. EXTRACTING ORIGINAL ORDER IDs")

refunds = refunds.withColumn(
    "original_order_id",
    F.regexp_replace(
        F.col("order_id"),
        "-R$",
        ""
    )
)

refunds.select(
    "order_id",
    "original_order_id",
    "gmv"
).show(5, truncate=False)


# ------------------------------------------------------------
# 4. CALCULATE TOTAL REFUND AMOUNT FOR EACH ORDER
# ------------------------------------------------------------
print("\n4. CALCULATING REFUNDED GMV")

refund_amounts = (
    refunds
    .withColumn(
        "refund_value",
        F.abs(F.col("gmv").cast("double"))
    )
    .groupBy("original_order_id")
    .agg(
        F.sum("refund_value").alias("refunded_gmv")
    )
)

refund_amounts.show(5)


# ------------------------------------------------------------
# 5. FILTER VALID DELIVERED ORDERS
# ------------------------------------------------------------
print("\n5. FILTERING DELIVERED ORDERS")

delivered = orders_dedup.filter(
    F.col("status") == "DELIVERED"
)

print("Total delivered orders:", delivered.count())


# ------------------------------------------------------------
# 6. JOIN REFUND AMOUNTS WITH DELIVERED ORDERS
# ------------------------------------------------------------
print("\n6. JOINING REFUNDS WITH ORIGINAL ORDERS")

delivered = delivered.join(
    refund_amounts,
    delivered["order_id"] == refund_amounts["original_order_id"],
    "left"
).drop("original_order_id")

# Replace missing refund amounts with zero
delivered = delivered.withColumn(
    "refunded_gmv",
    F.coalesce(F.col("refunded_gmv"), F.lit(0.0))
)


# ------------------------------------------------------------
# 7. CALCULATE NET GMV
# ------------------------------------------------------------
print("\n7. CALCULATING NET GMV")

delivered = delivered.withColumn(
    "gmv",
    F.col("gmv").cast("double")
)

delivered = delivered.withColumn(
    "net_gmv",
    F.col("gmv") - F.col("refunded_gmv")
)

delivered.select(
    "order_id",
    "gmv",
    "refunded_gmv",
    "net_gmv"
).show(10, truncate=False)


# ------------------------------------------------------------
# 8. VERIFY FINAL CLEANED DELIVERED ORDERS
# ------------------------------------------------------------
print("\n8. FINAL DATA VERIFICATION")

print("Final delivered orders:", delivered.count())

print(
    "Orders with refunds:",
    delivered.filter(
        F.col("refunded_gmv") > 0
    ).count()
)

print(
    "Missing Net GMV:",
    delivered.filter(
        F.col("net_gmv").isNull()
    ).count()
)

print(
    "Remaining duplicate order IDs:",
    delivered.count()
    - delivered.select("order_id").distinct().count()
)

# Check that every unique refund matches a delivered order
unmatched_refunds = refund_amounts.join(
    delivered.select("order_id"),
    refund_amounts["original_order_id"] == delivered["order_id"],
    "left_anti"
)

print("Unmatched refund records:", unmatched_refunds.count())

print("\nSTEP 8 COMPLETED SUCCESSFULLY!")

# COMMAND ----------

# ==========================================================
# STEP 9: PREPARE CLEANED DATASET FOR BUSINESS ANALYSIS
# ==========================================================

from pyspark.sql import functions as F

# ----------------------------------------------------------
# 1. EXTRACT ORDER HOUR FROM IST TIMESTAMP
# ----------------------------------------------------------

print("1. EXTRACTING ORDER HOUR")

delivered = delivered.withColumn(
    "hour",
    F.hour(F.col("created_at_ist"))
)


# ----------------------------------------------------------
# 2. CLASSIFY NIGHT AND DAY ORDERS
# ----------------------------------------------------------

print("\n2. CLASSIFYING NIGHT AND DAY ORDERS")

delivered = delivered.withColumn(
    "hour_band",
    F.when(
        F.col("hour").between(0, 3),
        "Night"
    ).otherwise("Day")
)

delivered.groupBy("hour_band").count().show()


# ----------------------------------------------------------
# 3. IDENTIFY ORDERS PLACED SINCE LAUNCH
# ----------------------------------------------------------

print("\n3. IDENTIFYING ORDERS SINCE LAUNCH")

delivered = delivered.withColumn(
    "since_launch",
    F.col("created_at_ist") >=
    F.lit("2026-09-28 00:00:00").cast("timestamp")
)

delivered.groupBy("since_launch").count().show()


# ----------------------------------------------------------
# 4. EXTRACT ORDER WEEK
# ----------------------------------------------------------

print("\n4. EXTRACTING ORDER WEEK")

delivered = delivered.withColumn(
    "order_week",
    F.to_date(F.date_trunc("week", F.col("created_at_ist")))
)


# ----------------------------------------------------------
# 5. CALCULATE ON-TIME DELIVERY
# ----------------------------------------------------------

print("\n5. CALCULATING ON-TIME DELIVERY")

delivered = delivered.withColumn(
    "on_time",
    F.col("delivered_minutes").cast("double") <=
    F.col("promised_minutes").cast("double")
)


# ----------------------------------------------------------
# 6. CONVERT FINANCIAL COLUMNS INTO NUMERIC VALUES
# ----------------------------------------------------------

print("\n6. CONVERTING FINANCIAL DATA TYPES")

delivered = (
    delivered
    .withColumn("discount", F.col("discount").cast("double"))
    .withColumn("delivery_fee", F.col("delivery_fee").cast("double"))
)


# ----------------------------------------------------------
# 7. REGISTER DATAFRAME AS SQL TEMPORARY VIEW
# ----------------------------------------------------------

print("\n7. CREATING SQL VIEW")

delivered.createOrReplaceTempView("cleaned_orders")

print("SQL view created: cleaned_orders")


# ----------------------------------------------------------
# 8. VERIFY FINAL DATASET
# ----------------------------------------------------------

print("\n8. FINAL VERIFICATION")

print("Total delivered orders:", delivered.count())

print(
    "Orders since launch:",
    delivered.filter(F.col("since_launch")).count()
)

print(
    "Night orders since launch:",
    delivered.filter(
        F.col("since_launch") &
        (F.col("hour_band") == "Night")
    ).count()
)

print(
    "Missing timestamps:",
    delivered.filter(
        F.col("created_at_ist").isNull()
    ).count()
)

print("\nSTEP 9 COMPLETED!")

# COMMAND ----------

delivered.printSchema()

# COMMAND ----------

print("Cleaned delivered orders:", delivered.count())

# COMMAND ----------

display(delivered.limit(10))

# COMMAND ----------

# ==========================================================
# VERIFY CLEANED DATASET
# ==========================================================

from pyspark.sql import functions as F

print("Total Delivered Orders:", delivered.count())

print(
    "Unique Cities:",
    delivered.select("city").distinct().count()
)

print(
    "Missing IST Timestamps:",
    delivered.filter(
        F.col("created_at_ist").isNull()
    ).count()
)

print(
    "Duplicate Order IDs:",
    delivered.count()
    - delivered.select("order_id").distinct().count()
)

print(
    "Missing Net GMV:",
    delivered.filter(
        F.col("net_gmv").isNull()
    ).count()
)

# COMMAND ----------

# ==========================================================
# SAVE CLEANED DATA AS DELTA TABLE
# ==========================================================

delivered.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("default.zepto_cleaned_orders")

print("Cleaned Delta table saved successfully!")

# COMMAND ----------

