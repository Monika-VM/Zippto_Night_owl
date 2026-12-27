# Databricks notebook source
# orders.csv : /Volumes/manu2/default/zipto_data/.csv/orders.csv
# riders.csv: /Volumes/manu2/default/zipto_data/.csv/riders.csv
# stores.csv : /Volumes/manu2/default/zipto_data/.csv/stores.csv
# customers.csv: /Volumes/manu2/default/zipto_data/.csv/customers.csv
# cost_rider_by_hour.csv : /Volumes/manu2/default/zipto_data/.csv/cost_rider_by_hour.csv
#experiment_assignment.csv : /Volumes/manu2/default/zipto_data/.csv/experiment_assignment.csv

#cost_sheet.json :/Volumes/manu2/default/zipto_data/.json/cost_sheet.json

# COMMAND ----------

# ==========================================================
# STEP 13: LOAD CLEANED DATA FOR SQL ANALYSIS
# ==========================================================

orders = spark.table("default.zepto_cleaned_orders")

print("Total cleaned orders:", orders.count())

orders.createOrReplaceTempView("cleaned_orders")

print("SQL view created successfully!")

# COMMAND ----------

# ==========================================================
# BUSINESS QUESTIONS 1 TO 5
# ==========================================================

# Q1: Total cleaned delivered orders
print("\nQ1: TOTAL DELIVERED ORDERS")

q1 = spark.sql("""
    SELECT COUNT(*) AS total_delivered_orders
    FROM cleaned_orders
""")
display(q1)


# Q2: Net GMV by city since launch
print("\nQ2: NET GMV BY CITY")

q2 = spark.sql("""
    SELECT
        city,
        ROUND(SUM(net_gmv), 2) AS net_gmv
    FROM cleaned_orders
    WHERE since_launch = true
    GROUP BY city
    ORDER BY net_gmv DESC
""")
display(q2)


# Q3: Night order percentage
print("\nQ3: NIGHT ORDER PERCENTAGE")

q3 = spark.sql("""
    SELECT
        ROUND(
            100.0 * SUM(
                CASE WHEN hour_band = 'Night'
                THEN 1 ELSE 0 END
            ) / COUNT(*),
            2
        ) AS night_order_percentage
    FROM cleaned_orders
    WHERE since_launch = true
""")
display(q3)


# Q4: Average order value
print("\nQ4: AVERAGE ORDER VALUE")

q4 = spark.sql("""
    SELECT
        hour_band,
        ROUND(AVG(gmv), 2) AS average_order_value
    FROM cleaned_orders
    WHERE since_launch = true
    GROUP BY hour_band
""")
display(q4)


# Q5: On-time delivery percentage
print("\nQ5: ON-TIME DELIVERY PERCENTAGE")

q5 = spark.sql("""
    SELECT
        hour_band,
        ROUND(
            100.0 * SUM(
                CASE WHEN on_time = true
                THEN 1 ELSE 0 END
            ) / COUNT(*),
            2
        ) AS on_time_percentage
    FROM cleaned_orders
    WHERE since_launch = true
    GROUP BY hour_band
""")
display(q5)

print("\nQUESTIONS 1 TO 5 COMPLETED!")

# COMMAND ----------

# ==========================================================
# Q6 - STEP 1: LOAD COST DATA
# ==========================================================

from pyspark.sql import functions as F

# Set your existing volume path
# csv_path was defined while loading previous files

rider_costs = spark.read.csv("/Volumes/manu2/default/zipto_data/.csv/cost_rider_by_hour.csv",header=True)
stores = spark.read.csv("/Volumes/manu2/default/zipto_data/.csv/stores.csv",header=True)



# Load the cost sheet
# Replace csv_path's parent with the JSON folder

cost_sheet = spark.read.json("/Volumes/manu2/default/zipto_data/.json/cost_sheet.json",multiLine=True)

print("RIDER COSTS")
display(rider_costs)

print("STORES")
display(stores)

print("COST SHEET")
display(cost_sheet)

# COMMAND ----------

# ==========================================================
# Q6 - STEP 2: CALCULATE ORDER-LEVEL UNIT ECONOMICS
# ==========================================================

from pyspark.sql import functions as F

# Read cost assumptions
settings = cost_sheet.first()

gross_margin_rate = float(settings["gross_margin_on_goods"])
packaging_cost = float(settings["packaging_cost_per_order"])

night_store_cost = float(
    settings["night_store_cost_per_store_per_night_inr"]
)

# Load cleaned data
orders = spark.table("default.zepto_cleaned_orders")

# Standardize rider-cost numeric fields
rider_costs = (
    rider_costs
    .withColumn("hour", F.col("hour").cast("int"))
    .withColumn(
        "rider_cost_per_order",
        F.col("rider_cost_per_order").cast("double")
    )
)

# Attach rider costs by order hour
orders_cost = orders.join(
    rider_costs,
    on="hour",
    how="left"
)

# Revenue after discounts and refunds
orders_cost = orders_cost.withColumn(
    "net_revenue",
    (
        F.col("gmv")
        - F.col("discount")
        - F.col("refunded_gmv")
    ) * F.lit(gross_margin_rate)
    + F.col("delivery_fee")
)

# Contribution margin before fixed store costs
orders_cost = orders_cost.withColumn(
    "margin_before_store_cost",
    F.col("net_revenue")
    - F.col("rider_cost_per_order")
    - F.lit(packaging_cost)
)

print("Missing rider costs:",
    orders_cost.filter(
        F.col("rider_cost_per_order").isNull()
    ).count()
)

display(
    orders_cost.select(
        "order_id",
        "hour_band",
        "gmv",
        "discount",
        "refunded_gmv",
        "net_revenue",
        "rider_cost_per_order",
        "margin_before_store_cost"
    ).limit(10)
)

# COMMAND ----------

# ==========================================================
# Q6 - STEP 3: ALLOCATE FIXED NIGHT-STORE COSTS
# ==========================================================

# Number of nights in the 8-week launch period
number_of_nights = 56

# Count night-enabled stores in each city
enabled_stores = (
    stores
    .filter(
        F.lower(F.col("night_enabled").cast("string")) == "true"
    )
    .groupBy("city")
    .agg(
        F.countDistinct("store_id").alias("enabled_store_count")
    )
)

# Fixed store cost for every enabled store-night
city_store_costs = enabled_stores.withColumn(
    "total_night_store_cost",
    F.col("enabled_store_count")
    * F.lit(number_of_nights)
    * F.lit(night_store_cost)
)

# Count night orders since launch by city
night_order_counts = (
    orders_cost
    .filter(
        (F.col("since_launch") == True) &
        (F.col("hour_band") == "Night")
    )
    .groupBy("city")
    .agg(
        F.count("*").alias("city_night_orders")
    )
)

# Calculate allocated store cost per night order
city_allocations = (
    city_store_costs
    .join(night_order_counts, on="city", how="left")
    .withColumn(
        "allocated_store_cost_per_order",
        F.when(
            F.col("city_night_orders") > 0,
            F.col("total_night_store_cost")
            / F.col("city_night_orders")
        )
    )
)

display(city_allocations)

# COMMAND ----------

# ==========================================================
# Q6 - STEP 4: FINAL CONTRIBUTION MARGIN
# ==========================================================

orders_cost = orders_cost.join(
    city_allocations.select(
        "city",
        "allocated_store_cost_per_order"
    ),
    on="city",
    how="left"
)

# Apply fixed costs only to night orders since launch
orders_cost = orders_cost.withColumn(
    "night_store_cost_allocated",
    F.when(
        (F.col("since_launch") == True) &
        (F.col("hour_band") == "Night"),
        F.col("allocated_store_cost_per_order")
    ).otherwise(F.lit(0.0))
)

# Calculate contribution margin
orders_cost = orders_cost.withColumn(
    "contribution_margin",
    F.col("margin_before_store_cost")
    - F.col("night_store_cost_allocated")
)

# Register SQL view
orders_cost.createOrReplaceTempView("orders_with_margin")

print("Unit economics view created!")

print("Missing margins:",
    orders_cost.filter(
        F.col("since_launch") &
        F.col("contribution_margin").isNull()
    ).count()
)

# COMMAND ----------

# ==========================================================
# Q6: CONTRIBUTION MARGIN PER ORDER
# ==========================================================

q6 = spark.sql("""
    SELECT
        hour_band,
        COUNT(*) AS total_orders,
        ROUND(SUM(net_revenue), 2) AS total_net_revenue,
        ROUND(SUM(rider_cost_per_order), 2) AS total_rider_cost,
        ROUND(SUM(night_store_cost_allocated), 2)
            AS total_night_store_cost,
        ROUND(
            SUM(contribution_margin) / COUNT(*),
            2
        ) AS margin_per_order
    FROM orders_with_margin
    WHERE since_launch = true
    GROUP BY hour_band
    ORDER BY hour_band
""")

display(q6)

# COMMAND ----------

# ==========================================================
# Q7: CITY WITH THE MOST NEGATIVE NIGHT CONTRIBUTION MARGIN
# ==========================================================

q7 = spark.sql("""
    SELECT
        city,
        COUNT(*) AS night_orders,
        ROUND(
            SUM(contribution_margin),
            2
        ) AS total_contribution_margin,
        ROUND(
            SUM(contribution_margin) / COUNT(*),
            2
        ) AS margin_per_night_order
    FROM orders_with_margin
    WHERE since_launch = true
      AND hour_band = 'Night'
    GROUP BY city
    ORDER BY margin_per_night_order ASC
""")

display(q7)

# COMMAND ----------

# ==========================================================
# Q8: NIGHT REPEAT RATE SINCE LAUNCH
# ==========================================================

q8 = spark.sql("""
    WITH customer_night_orders AS (
        SELECT
            customer_id,
            COUNT(*) AS night_order_count
        FROM cleaned_orders
        WHERE since_launch = true
          AND hour_band = 'Night'
        GROUP BY customer_id
    )

    SELECT
        COUNT(*) AS total_night_customers,

        SUM(
            CASE
                WHEN night_order_count >= 2
                THEN 1
                ELSE 0
            END
        ) AS repeat_night_customers,

        ROUND(
            100.0 * SUM(
                CASE
                    WHEN night_order_count >= 2
                    THEN 1
                    ELSE 0
                END
            ) / COUNT(*),
            2
        ) AS night_repeat_rate_percentage

    FROM customer_night_orders
""")

display(q8)

# COMMAND ----------

# ==========================================================
# Q9: REFUND RATE FOR NIGHT AND DAY ORDERS
# ==========================================================

q9 = spark.sql("""
    SELECT
        hour_band,
        COUNT(*) AS total_orders,
        ROUND(SUM(gmv), 2) AS total_gmv,
        ROUND(SUM(refunded_gmv), 2) AS total_refunded_gmv,
        ROUND(
            100.0 * SUM(refunded_gmv)
            / NULLIF(SUM(gmv), 0),
            2
        ) AS refund_rate_percentage
    FROM cleaned_orders
    WHERE since_launch = true
    GROUP BY hour_band
    ORDER BY hour_band
""")

display(q9)

# COMMAND ----------

# ==========================================================
# Q10: DUPLICATE ORDER ROWS REMOVED
# ==========================================================

from pyspark.sql import functions as F

# Reload raw orders as strings
raw_orders = spark.read.csv("/Volumes/manu2/default/zipto_data/.csv/orders.csv",header=True)

# Remove test orders first
real_orders = raw_orders.filter(
    F.lower(F.trim(F.col("is_test"))) == "false"
)

# Count duplicate order IDs
total_real_rows = real_orders.count()

unique_real_ids = (
    real_orders.select("order_id")
    .distinct()
    .count()
)

duplicates_removed = total_real_rows - unique_real_ids

print("Rows after removing test orders:", total_real_rows)
print("Unique order IDs:", unique_real_ids)
print("Duplicate rows removed:", duplicates_removed)

# COMMAND ----------

# ==========================================================
# Q11: COUNT RAW UTC TIMESTAMP ROWS
# ==========================================================

from pyspark.sql import functions as F

raw_orders = spark.read.csv("/Volumes/manu2/default/zipto_data/.csv/orders.csv",header=True)
q11 = raw_orders.filter(
    F.trim(F.col("created_at")).endswith("Z")
).count()

print("Q11 - Raw UTC timestamp rows:", q11)


# COMMAND ----------

# MAGIC %md
# MAGIC We need:
# MAGIC
# MAGIC Night orders per assigned user = Total night orders ÷ Total assigned users
# MAGIC
# MAGIC Then:
# MAGIC
# MAGIC Lift (%) = ((Free-delivery rate − Control rate) ÷ Control rate) × 100
# MAGIC

# COMMAND ----------

# ==========================================================
# Q12 - STEP 1: LOAD EXPERIMENT ASSIGNMENTS
# ==========================================================

assignments = spark.read.csv("/Volumes/manu2/default/zipto_data/.csv/experiment_assignment.csv",header=True)

print("Total assigned users:", assignments.count())

assignments.groupBy("experiment_group").count().show()

# COMMAND ----------

# ==========================================================
# Q12 - STEP 2: CALCULATE EXPERIMENT RESULTS
# ==========================================================

# Create a temporary SQL view
assignments.createOrReplaceTempView("experiment_assignments")

q12 = spark.sql("""
    WITH assigned_users AS (
        SELECT
            customer_id,
            experiment_group
        FROM experiment_assignments
    ),

    night_orders AS (
        SELECT
            customer_id,
            COUNT(*) AS night_order_count
        FROM cleaned_orders
        WHERE since_launch = true
          AND hour_band = 'Night'
        GROUP BY customer_id
    ),

    user_results AS (
        SELECT
            a.customer_id,
            a.experiment_group,
            COALESCE(n.night_order_count, 0) AS night_order_count
        FROM assigned_users a
        LEFT JOIN night_orders n
            ON a.customer_id = n.customer_id
    )

    SELECT
        experiment_group,
        COUNT(*) AS assigned_users,
        SUM(night_order_count) AS total_night_orders,
        ROUND(
            AVG(night_order_count),
            4
        ) AS night_orders_per_assigned_user
    FROM user_results
    GROUP BY experiment_group
    ORDER BY experiment_group
""")

display(q12)

# COMMAND ----------

# ==========================================================
# Q12 - STEP 3: CALCULATE PERCENTAGE LIFT
# ==========================================================

results = {
    row["experiment_group"]: row
    for row in q12.collect()
}

free_rate = (
    results["free_delivery"]["total_night_orders"]
    / results["free_delivery"]["assigned_users"]
)

control_rate = (
    results["control"]["total_night_orders"]
    / results["control"]["assigned_users"]
)

lift = (
    (free_rate - control_rate) / control_rate
) * 100

print("Free Delivery Night Orders/User:", round(free_rate, 4))
print("Control Night Orders/User:", round(control_rate, 4))
print("Percentage Lift:", round(lift, 2), "%")

# COMMAND ----------

