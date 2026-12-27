# Databricks notebook source

assignments = spark.read.csv("/Volumes/manu2/default/zipto_data/.csv/experiment_assignment.csv",header=True)

print("Experiment assignments:", assignments.count())

# COMMAND ----------

# ==========================================================
# STEP 1: LOAD EXPERIMENT DATA
# ==========================================================

from pyspark.sql import functions as F

# Load experiment assignments
assignments = spark.read.csv("/Volumes/manu2/default/zipto_data/.csv/experiment_assignment.csv",header=True)
# Load customer information
customers = spark.read.csv("/Volumes/manu2/default/zipto_data/.csv/customers.csv",header=True)

# Load cleaned delivered orders
orders = spark.table("workspace.default.zepto_cleaned_orders")

print("Experiment assignments:", assignments.count())
print("Customers:", customers.count())
print("Cleaned delivered orders:", orders.count())

# COMMAND ----------

# ==========================================================
# STEP 2: LOAD CUSTOMERS AND CLEANED ORDERS
# ==========================================================

customers = spark.read.csv(
    "/Volumes/manu2/default/zipto_data/.csv/customers.csv",
    header=True)

    # ==========================================================
# STEP 1: LOAD CLEANED ORDERS
# ==========================================================

orders = spark.table("workspace.default.zepto_cleaned_orders")

print("Cleaned delivered orders:", orders.count())

display(orders.limit(5))


# COMMAND ----------

# ==========================================================
# STEP 2: VERIFY EXPERIMENT DATA
# ==========================================================

print("Experiment assignments:", assignments.count())
print("Customers:", customers.count())
print("Cleaned orders:", orders.count())

# COMMAND ----------

# ==========================================================
# STEP 3: CHECK EXPERIMENT RANDOMISATION
# ==========================================================

from pyspark.sql import functions as F

# ----------------------------------------------------------
# 1. CHECK EXPERIMENT GROUP DISTRIBUTION
# ----------------------------------------------------------

print("1. EXPERIMENT GROUP DISTRIBUTION")

assignments.groupBy("experiment_group").count().show()


# ----------------------------------------------------------
# 2. CHECK DUPLICATE CUSTOMER ASSIGNMENTS
# ----------------------------------------------------------

print("\n2. DUPLICATE CUSTOMER ASSIGNMENTS")

duplicate_assignments = (
    assignments
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate assignments:", duplicate_assignments.count())


# ----------------------------------------------------------
# 3. JOIN EXPERIMENT ASSIGNMENTS WITH CUSTOMERS
# ----------------------------------------------------------

print("\n3. JOINING CUSTOMER INFORMATION")

experiment_customers = assignments.join(
    customers.select(
        "customer_id",
        "city",
        "signup_date"
    ),
    on="customer_id",
    how="left"
)

print("Total experiment customers:", experiment_customers.count())


# ----------------------------------------------------------
# 4. CHECK CITY BALANCE
# ----------------------------------------------------------

print("\n4. CITY BALANCE BETWEEN GROUPS")

city_balance = (
    experiment_customers
    .groupBy("city", "experiment_group")
    .count()
    .orderBy("city", "experiment_group")
)

display(city_balance)


# ----------------------------------------------------------
# 5. CHECK MISSING CUSTOMER INFORMATION
# ----------------------------------------------------------

print("\n5. MISSING CUSTOMER CITIES")

print(
    "Missing cities:",
    experiment_customers.filter(
        F.col("city").isNull()
    ).count()
)

print("\nRANDOMISATION CHECK COMPLETED!")

# COMMAND ----------

# ==========================================================
# STEP 4: NIGHT CONVERSION RATE BY EXPERIMENT GROUP
# ==========================================================

from pyspark.sql import functions as F

# ----------------------------------------------------------
# 1. IDENTIFY CUSTOMERS WHO PLACED NIGHT ORDERS
# ----------------------------------------------------------

print("1. IDENTIFYING NIGHT ORDER CUSTOMERS")

night_customers = (
    orders
    .filter(
        (F.col("since_launch") == True) &
        (F.col("hour_band") == "Night")
    )
    .select("customer_id")
    .distinct()
)

print("Unique night customers:", night_customers.count())


# ----------------------------------------------------------
# 2. JOIN WITH ALL ASSIGNED CUSTOMERS
# ----------------------------------------------------------

print("\n2. JOINING WITH EXPERIMENT ASSIGNMENTS")

conversion_data = assignments.join(
    night_customers.withColumn(
        "converted",
        F.lit(1)
    ),
    on="customer_id",
    how="left"
)

# Users without night orders are non-converters
conversion_data = conversion_data.withColumn(
    "converted",
    F.coalesce(F.col("converted"), F.lit(0))
)


# ----------------------------------------------------------
# 3. CALCULATE CONVERSION RATE
# ----------------------------------------------------------

print("\n3. CALCULATING CONVERSION RATE")

conversion_results = (
    conversion_data
    .groupBy("experiment_group")
    .agg(
        F.count("*").alias("assigned_users"),
        F.sum("converted").alias("converted_users")
    )
    .withColumn(
        "conversion_rate_percentage",
        F.round(
            F.col("converted_users")
            / F.col("assigned_users") * 100,
            2
        )
    )
)

display(conversion_results)

print("\nSTEP 4 COMPLETED!")


# COMMAND ----------

# ==========================================================
# STEP 5: CONVERSION SIGNIFICANCE TEST
# ==========================================================

import math
from scipy.stats import norm

# ----------------------------------------------------------
# 1. COLLECT CONVERSION RESULTS
# ----------------------------------------------------------

results = {
    row["experiment_group"]: row
    for row in conversion_results.collect()
}

control = results["control"]
free = results["free_delivery"]

n_control = int(control["assigned_users"])
n_free = int(free["assigned_users"])

x_control = int(control["converted_users"])
x_free = int(free["converted_users"])

# ----------------------------------------------------------
# 2. CALCULATE CONVERSION RATES
# ----------------------------------------------------------

p_control = x_control / n_control
p_free = x_free / n_free

difference = p_free - p_control

# ----------------------------------------------------------
# 3. CALCULATE POOLED STANDARD ERROR
# ----------------------------------------------------------

pooled_p = (
    (x_control + x_free)
    / (n_control + n_free)
)

pooled_se = math.sqrt(
    pooled_p * (1 - pooled_p)
    * (1/n_control + 1/n_free)
)

# ----------------------------------------------------------
# 4. CALCULATE Z-SCORE AND P-VALUE
# ----------------------------------------------------------

z_score = difference / pooled_se

p_value = 2 * norm.sf(abs(z_score))

# ----------------------------------------------------------
# 5. CALCULATE 95% CONFIDENCE INTERVAL
# ----------------------------------------------------------

unpooled_se = math.sqrt(
    p_free * (1 - p_free) / n_free
    + p_control * (1 - p_control) / n_control
)

ci_lower = difference - 1.96 * unpooled_se
ci_upper = difference + 1.96 * unpooled_se

# ----------------------------------------------------------
# 6. DISPLAY RESULTS
# ----------------------------------------------------------

print("CONTROL CONVERSION:", round(p_control * 100, 2), "%")
print("FREE DELIVERY CONVERSION:", round(p_free * 100, 2), "%")

print("\nABSOLUTE DIFFERENCE:",
      round(difference * 100, 3), "percentage points")

print("Z-SCORE:", round(z_score, 4))
print("P-VALUE:", round(p_value, 6))

print(
    "95% CONFIDENCE INTERVAL:",
    round(ci_lower * 100, 3),
    "to",
    round(ci_upper * 100, 3),
    "percentage points"
)

if p_value < 0.05:
    print("\nRESULT: Statistically significant at 5% level")
else:
    print("\nRESULT: Not statistically significant at 5% level")

# COMMAND ----------

# ==========================================================
# STEP 6: NIGHT ORDER FREQUENCY ANALYSIS
# ==========================================================

from pyspark.sql import functions as F

# ----------------------------------------------------------
# 1. COUNT NIGHT ORDERS PER CUSTOMER
# ----------------------------------------------------------

print("1. COUNTING NIGHT ORDERS PER CUSTOMER")

night_order_counts = (
    orders
    .filter(
        (F.col("since_launch") == True) &
        (F.col("hour_band") == "Night")
    )
    .groupBy("customer_id")
    .agg(
        F.count("*").alias("night_order_count")
    )
)


# ----------------------------------------------------------
# 2. JOIN WITH ALL ASSIGNED CUSTOMERS
# ----------------------------------------------------------

print("\n2. JOINING WITH ALL ASSIGNED USERS")

frequency_data = (
    assignments
    .join(
        night_order_counts,
        on="customer_id",
        how="left"
    )
    .withColumn(
        "night_order_count",
        F.coalesce(
            F.col("night_order_count"),
            F.lit(0)
        )
    )
)


# ----------------------------------------------------------
# 3. CALCULATE FREQUENCY BY EXPERIMENT GROUP
# ----------------------------------------------------------

print("\n3. CALCULATING NIGHT ORDER FREQUENCY")

frequency_results = (
    frequency_data
    .groupBy("experiment_group")
    .agg(
        F.count("*").alias("assigned_users"),
        F.sum("night_order_count").alias("total_night_orders"),
        F.avg("night_order_count").alias("avg_night_orders_per_user"),
        F.stddev_samp("night_order_count").alias("stddev_night_orders")
    )
)

display(frequency_results)

print("\nSTEP 6 COMPLETED!")

# COMMAND ----------

# ==========================================================
# STEP 7: NIGHT ORDER FREQUENCY SIGNIFICANCE TEST
# ==========================================================

import math
from scipy.stats import t

# ----------------------------------------------------------
# 1. COLLECT FREQUENCY STATISTICS
# ----------------------------------------------------------

results = {
    row["experiment_group"]: row
    for row in frequency_results.collect()
}

control = results["control"]
free = results["free_delivery"]

n_c = int(control["assigned_users"])
n_f = int(free["assigned_users"])

mean_c = float(control["avg_night_orders_per_user"])
mean_f = float(free["avg_night_orders_per_user"])

sd_c = float(control["stddev_night_orders"])
sd_f = float(free["stddev_night_orders"])


# ----------------------------------------------------------
# 2. CALCULATE MEAN DIFFERENCE
# ----------------------------------------------------------

difference = mean_f - mean_c

lift = (difference / mean_c) * 100


# ----------------------------------------------------------
# 3. CALCULATE STANDARD ERROR
# ----------------------------------------------------------

var_c = sd_c ** 2
var_f = sd_f ** 2

se = math.sqrt(
    var_c / n_c + var_f / n_f
)


# ----------------------------------------------------------
# 4. CALCULATE WELCH T-STATISTIC
# ----------------------------------------------------------

t_stat = difference / se

df = (
    (var_c/n_c + var_f/n_f) ** 2
    /
    (
        ((var_c/n_c) ** 2 / (n_c - 1))
        +
        ((var_f/n_f) ** 2 / (n_f - 1))
    )
)

p_value = 2 * t.sf(abs(t_stat), df)


# ----------------------------------------------------------
# 5. CALCULATE 95% CONFIDENCE INTERVAL
# ----------------------------------------------------------

critical_value = t.ppf(0.975, df)

ci_lower = difference - critical_value * se
ci_upper = difference + critical_value * se


# ----------------------------------------------------------
# 6. DISPLAY RESULTS
# ----------------------------------------------------------

print("CONTROL MEAN:", round(mean_c, 4))
print("FREE DELIVERY MEAN:", round(mean_f, 4))

print("\nABSOLUTE DIFFERENCE:", round(difference, 4))
print("PERCENTAGE LIFT:", round(lift, 2), "%")

print("\nT-STATISTIC:", round(t_stat, 4))
print("P-VALUE:", round(p_value, 8))

print(
    "95% CONFIDENCE INTERVAL:",
    round(ci_lower, 4),
    "to",
    round(ci_upper, 4),
    "orders per assigned user"
)

if p_value < 0.05:
    print("\nRESULT: Statistically significant at 5% level")
else:
    print("\nRESULT: Not statistically significant at 5% level")

# COMMAND ----------

# ==========================================================
# STEP 8: NIGHT AOV ANALYSIS BY EXPERIMENT GROUP
# ==========================================================

from pyspark.sql import functions as F

# ----------------------------------------------------------
# 1. FILTER NIGHT ORDERS SINCE LAUNCH
# ----------------------------------------------------------

print("1. FILTERING NIGHT ORDERS")

night_orders = orders.filter(
    (F.col("since_launch") == True) &
    (F.col("hour_band") == "Night")
)

print("Total night orders:", night_orders.count())


# ----------------------------------------------------------
# 2. JOIN EXPERIMENT ASSIGNMENTS
# ----------------------------------------------------------

print("\n2. JOINING EXPERIMENT GROUPS")

night_experiment = night_orders.join(
    assignments.select(
        "customer_id",
        "experiment_group"
    ),
    on="customer_id",
    how="inner"
)

print("Matched night orders:", night_experiment.count())


# ----------------------------------------------------------
# 3. CALCULATE AOV BY EXPERIMENT GROUP
# ----------------------------------------------------------

print("\n3. CALCULATING NIGHT AOV")

aov_results = (
    night_experiment
    .groupBy("experiment_group")
    .agg(
        F.count("*").alias("night_orders"),
        F.sum("gmv").alias("total_gmv"),
        F.avg("gmv").alias("average_order_value"),
        F.stddev_samp("gmv").alias("stddev_aov")
    )
)

display(aov_results)

print("\nSTEP 8 COMPLETED!")

# COMMAND ----------

# ==========================================================
# STEP 9: CUSTOMER-LEVEL BOOTSTRAP FOR NIGHT AOV
# ==========================================================

from pyspark.sql import functions as F
import numpy as np

# ----------------------------------------------------------
# 1. AGGREGATE NIGHT GMV AND ORDERS BY CUSTOMER
# ----------------------------------------------------------

customer_aov = (
    night_experiment
    .groupBy("customer_id", "experiment_group")
    .agg(
        F.sum("gmv").alias("customer_gmv"),
        F.count("*").alias("customer_orders")
    )
)

# Include assigned users with zero night orders
customer_aov = (
    assignments
    .select("customer_id", "experiment_group")
    .join(
        customer_aov.select(
            "customer_id",
            "customer_gmv",
            "customer_orders"
        ),
        on="customer_id",
        how="left"
    )
    .fillna({
        "customer_gmv": 0.0,
        "customer_orders": 0
    })
)

# ----------------------------------------------------------
# 2. COLLECT CUSTOMER-LEVEL DATA
# ----------------------------------------------------------

data = customer_aov.select(
    "experiment_group",
    "customer_gmv",
    "customer_orders"
).toPandas()

control = data[
    data["experiment_group"] == "control"
][["customer_gmv", "customer_orders"]].to_numpy()

free = data[
    data["experiment_group"] == "free_delivery"
][["customer_gmv", "customer_orders"]].to_numpy()

# ----------------------------------------------------------
# 3. RUN CUSTOMER-LEVEL BOOTSTRAP
# ----------------------------------------------------------

rng = np.random.default_rng(42)

bootstrap_differences = []

for _ in range(2000):

    c_sample = control[
        rng.integers(0, len(control), len(control))
    ]

    f_sample = free[
        rng.integers(0, len(free), len(free))
    ]

    c_orders = c_sample[:, 1].sum()
    f_orders = f_sample[:, 1].sum()

    if c_orders == 0 or f_orders == 0:
        continue

    c_aov = c_sample[:, 0].sum() / c_orders
    f_aov = f_sample[:, 0].sum() / f_orders

    bootstrap_differences.append(f_aov - c_aov)

# ----------------------------------------------------------
# 4. CALCULATE CONFIDENCE INTERVAL
# ----------------------------------------------------------

bootstrap_differences = np.array(bootstrap_differences)

ci_lower, ci_upper = np.percentile(
    bootstrap_differences,
    [2.5, 97.5]
)

observed_difference = (
    free[:, 0].sum() / free[:, 1].sum()
    -
    control[:, 0].sum() / control[:, 1].sum()
)

print("Observed AOV difference: ₹", round(observed_difference, 2))

print(
    "95% Bootstrap CI: ₹",
    round(ci_lower, 2),
    "to ₹",
    round(ci_upper, 2)
)

if ci_lower > 0 or ci_upper < 0:
    print("Result: CI excludes zero")
else:
    print("Result: CI includes zero")

# COMMAND ----------

# ==========================================================
# STEP 10A: CHECK AVAILABLE TABLES
# ==========================================================

spark.sql("""
    SHOW TABLES IN workspace.default
""").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW TABLES IN workspace.default").show(truncate=False)

# COMMAND ----------

# ==========================================================
# STEP 10: LOAD CONTRIBUTION MARGIN DATA
# ==========================================================

margin_orders = spark.table(
    "workspace.default.zepto_orders_margin"
)

print("Total margin orders:", margin_orders.count())

print("\nContribution margin columns:")
print(margin_orders.columns)

display(
    margin_orders.select(
        "order_id",
        "hour_band",
        "contribution_margin"
    ).limit(5)
)

# COMMAND ----------

# ==========================================================
# STEP 11: EXPERIMENT CONTRIBUTION MARGIN ANALYSIS
# ==========================================================

from pyspark.sql import functions as F

# ----------------------------------------------------------
# 1. FILTER NIGHT ORDERS SINCE LAUNCH
# ----------------------------------------------------------

print("1. FILTERING NIGHT ORDERS SINCE LAUNCH")

night_margin_orders = margin_orders.filter(
    (F.col("since_launch") == True) &
    (F.col("hour_band") == "Night")
)

print("Total night orders:", night_margin_orders.count())


# ----------------------------------------------------------
# 2. JOIN EXPERIMENT ASSIGNMENTS
# ----------------------------------------------------------

print("\n2. JOINING EXPERIMENT GROUPS")

night_margin_experiment = night_margin_orders.join(
    assignments.select(
        "customer_id",
        "experiment_group"
    ),
    on="customer_id",
    how="inner"
)

print("Matched night orders:", night_margin_experiment.count())


# ----------------------------------------------------------
# 3. CALCULATE CONTRIBUTION MARGIN BY GROUP
# ----------------------------------------------------------

print("\n3. CONTRIBUTION MARGIN BY EXPERIMENT GROUP")

margin_results = (
    night_margin_experiment
    .groupBy("experiment_group")
    .agg(
        F.count("*").alias("night_orders"),
        F.sum("contribution_margin").alias("total_margin"),
        F.avg("contribution_margin").alias("margin_per_order")
    )
)

# ----------------------------------------------------------
# 4. INCLUDE ASSIGNED USERS IN THE DENOMINATOR
# ----------------------------------------------------------

assigned_counts = (
    assignments
    .groupBy("experiment_group")
    .agg(
        F.count("*").alias("assigned_users")
    )
)

margin_results = (
    margin_results
    .join(assigned_counts, on="experiment_group")
    .withColumn(
        "margin_per_assigned_user",
        F.col("total_margin") / F.col("assigned_users")
    )
)

display(margin_results)

print("\nSTEP 11 COMPLETED!")

# COMMAND ----------

# ==========================================================
# STEP 12: CONTRIBUTION MARGIN SIGNIFICANCE TEST
# ==========================================================

from pyspark.sql import functions as F
from scipy.stats import t
import math

# ----------------------------------------------------------
# 1. CALCULATE TOTAL NIGHT MARGIN PER CUSTOMER
# ----------------------------------------------------------

print("1. CALCULATING CUSTOMER-LEVEL MARGIN")

customer_margin = (
    night_margin_experiment
    .groupBy("customer_id")
    .agg(
        F.sum("contribution_margin").alias("customer_margin")
    )
)

# ----------------------------------------------------------
# 2. INCLUDE ALL ASSIGNED USERS
# ----------------------------------------------------------

print("\n2. INCLUDING ALL ASSIGNED USERS")

margin_user_data = (
    assignments
    .select("customer_id", "experiment_group")
    .join(
        customer_margin,
        on="customer_id",
        how="left"
    )
    .fillna({"customer_margin": 0.0})
)

print("Total assigned users:", margin_user_data.count())


# ----------------------------------------------------------
# 3. CALCULATE GROUP STATISTICS
# ----------------------------------------------------------

print("\n3. CALCULATING GROUP STATISTICS")

margin_stats = (
    margin_user_data
    .groupBy("experiment_group")
    .agg(
        F.count("*").alias("n"),
        F.avg("customer_margin").alias("mean_margin"),
        F.stddev_samp("customer_margin").alias("sd_margin")
    )
)

display(margin_stats)


# ----------------------------------------------------------
# 4. COLLECT STATISTICS
# ----------------------------------------------------------

stats = {
    row["experiment_group"]: row
    for row in margin_stats.collect()
}

control = stats["control"]
free = stats["free_delivery"]

n_c = int(control["n"])
n_f = int(free["n"])

mean_c = float(control["mean_margin"])
mean_f = float(free["mean_margin"])

sd_c = float(control["sd_margin"])
sd_f = float(free["sd_margin"])


# ----------------------------------------------------------
# 5. CALCULATE DIFFERENCE AND STANDARD ERROR
# ----------------------------------------------------------

difference = mean_f - mean_c

var_c = sd_c ** 2
var_f = sd_f ** 2

se = math.sqrt(
    var_c/n_c + var_f/n_f
)


# ----------------------------------------------------------
# 6. WELCH T-TEST
# ----------------------------------------------------------

t_stat = difference / se

df = (
    (var_c/n_c + var_f/n_f) ** 2
    /
    (
        ((var_c/n_c) ** 2 / (n_c - 1))
        +
        ((var_f/n_f) ** 2 / (n_f - 1))
    )
)

p_value = 2 * t.sf(abs(t_stat), df)


# ----------------------------------------------------------
# 7. CALCULATE 95% CONFIDENCE INTERVAL
# ----------------------------------------------------------

critical_value = t.ppf(0.975, df)

ci_lower = difference - critical_value * se
ci_upper = difference + critical_value * se


# ----------------------------------------------------------
# 8. DISPLAY RESULTS
# ----------------------------------------------------------

print("\nCONTROL MARGIN/USER: ₹", round(mean_c, 2))
print("FREE DELIVERY MARGIN/USER: ₹", round(mean_f, 2))

print("\nMARGIN DIFFERENCE: ₹", round(difference, 2))

print("T-STATISTIC:", round(t_stat, 4))
print("P-VALUE:", format(p_value, ".8g"))

print(
    "95% CONFIDENCE INTERVAL: ₹",
    round(ci_lower, 2),
    "to ₹",
    round(ci_upper, 2)
)

if p_value < 0.05:
    print("\nRESULT: Statistically significant")
else:
    print("\nRESULT: Not statistically significant")

# COMMAND ----------

# ==========================================================
# STEP 13: WEEKLY NOVELTY EFFECT ANALYSIS
# ==========================================================

from pyspark.sql import functions as F

# ----------------------------------------------------------
# 1. FILTER NIGHT ORDERS SINCE LAUNCH
# ----------------------------------------------------------

print("1. FILTERING NIGHT ORDERS")

weekly_night_orders = (
    orders
    .filter(
        (F.col("since_launch") == True) &
        (F.col("hour_band") == "Night")
    )
)

# ----------------------------------------------------------
# 2. JOIN EXPERIMENT GROUPS
# ----------------------------------------------------------

print("\n2. JOINING EXPERIMENT ASSIGNMENTS")

weekly_experiment = weekly_night_orders.join(
    assignments.select(
        "customer_id",
        "experiment_group"
    ),
    on="customer_id",
    how="inner"
)

# ----------------------------------------------------------
# 3. COUNT ORDERS BY WEEK AND GROUP
# ----------------------------------------------------------

print("\n3. CALCULATING WEEKLY ORDERS")

weekly_counts = (
    weekly_experiment
    .groupBy("order_week", "experiment_group")
    .agg(
        F.count("*").alias("night_orders")
    )
)

# ----------------------------------------------------------
# 4. GET ASSIGNED USER COUNTS
# ----------------------------------------------------------

assigned_counts = (
    assignments
    .groupBy("experiment_group")
    .agg(
        F.count("*").alias("assigned_users")
    )
)

# ----------------------------------------------------------
# 5. CALCULATE WEEKLY ORDERS PER ASSIGNED USER
# ----------------------------------------------------------

weekly_results = (
    weekly_counts
    .join(
        assigned_counts,
        on="experiment_group",
        how="left"
    )
    .withColumn(
        "orders_per_assigned_user",
        F.col("night_orders") / F.col("assigned_users")
    )
)

display(
    weekly_results.orderBy(
        "order_week",
        "experiment_group"
    )
)

print("\nSTEP 13 COMPLETED!")

# COMMAND ----------

# ==========================================================
# STEP 14: CALCULATE WEEKLY FREE DELIVERY LIFT
# ==========================================================

from pyspark.sql import functions as F

# ----------------------------------------------------------
# 1. SEPARATE CONTROL AND FREE DELIVERY GROUPS
# ----------------------------------------------------------

control_weekly = (
    weekly_results
    .filter(F.col("experiment_group") == "control")
    .select(
        "order_week",
        F.col("orders_per_assigned_user").alias("control_rate")
    )
)

free_weekly = (
    weekly_results
    .filter(F.col("experiment_group") == "free_delivery")
    .select(
        "order_week",
        F.col("orders_per_assigned_user").alias("free_rate")
    )
)

# ----------------------------------------------------------
# 2. JOIN BOTH GROUPS BY WEEK
# ----------------------------------------------------------

weekly_lift = control_weekly.join(
    free_weekly,
    on="order_week",
    how="inner"
)

# ----------------------------------------------------------
# 3. CALCULATE WEEKLY PERCENTAGE LIFT
# ----------------------------------------------------------

weekly_lift = weekly_lift.withColumn(
    "lift_percentage",
    F.round(
        (
            (F.col("free_rate") - F.col("control_rate"))
            / F.col("control_rate")
        ) * 100,
        2
    )
)

# ----------------------------------------------------------
# 4. DISPLAY WEEKLY LIFT
# ----------------------------------------------------------

display(
    weekly_lift.orderBy("order_week")
)

print("WEEKLY NOVELTY ANALYSIS COMPLETED!")

# COMMAND ----------

# MAGIC %pip install statsmodels
# MAGIC

# COMMAND ----------

# ==========================================================
# STEP 15: TEST WEEKLY NOVELTY EFFECT
# ==========================================================

import pandas as pd
import numpy as np
import statsmodels.api as sm

# ----------------------------------------------------------
# 1. PREPARE WEEKLY DATA
# ----------------------------------------------------------

weekly_pd = (
    weekly_results
    .orderBy("order_week", "experiment_group")
    .toPandas()
)

weekly_pd["order_week"] = pd.to_datetime(
    weekly_pd["order_week"]
)

# Create week index: 0 to 7
first_week = weekly_pd["order_week"].min()

weekly_pd["week_index"] = (
    (weekly_pd["order_week"] - first_week).dt.days // 7
)

# Treatment indicator
weekly_pd["treatment"] = (
    weekly_pd["experiment_group"] == "free_delivery"
).astype(int)

# Treatment-by-week interaction
weekly_pd["interaction"] = (
    weekly_pd["treatment"] * weekly_pd["week_index"]
)

# ----------------------------------------------------------
# 2. BUILD POISSON REGRESSION MODEL
# ----------------------------------------------------------

X = sm.add_constant(
    weekly_pd[
        ["treatment", "week_index", "interaction"]
    ]
)

y = weekly_pd["night_orders"]

# Offset adjusts for assigned group sizes
offset = np.log(weekly_pd["assigned_users"])

model = sm.GLM(
    y,
    X,
    family=sm.families.Poisson(),
    offset=offset
)

results = model.fit()

# ----------------------------------------------------------
# 3. DISPLAY MODEL RESULTS
# ----------------------------------------------------------

print(results.summary())

print("\nINTERACTION COEFFICIENT:",
      results.params["interaction"])

print("INTERACTION P-VALUE:",
      results.pvalues["interaction"])

if results.pvalues["interaction"] < 0.05:
    print("\nRESULT: Significant change in treatment effect over weeks")
else:
    print("\nRESULT: No significant weekly trend detected")

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 1: Prepare Dashboard Data in Databricks**

# COMMAND ----------

# ==========================================================
# M5 - STEP 1: PREPARE DASHBOARD DATA
# ==========================================================

from pyspark.sql import functions as F

# Load cost-enriched orders
margin_orders = spark.table(
    "workspace.default.zepto_orders_margin"
)

# Join experiment assignments
dashboard_df = margin_orders.join(
    assignments.select(
        "customer_id",
        "experiment_group"
    ),
    on="customer_id",
    how="left"
)

# Verify results
print("Total dashboard rows:", dashboard_df.count())

print(
    "Missing experiment groups:",
    dashboard_df.filter(
        F.col("experiment_group").isNull()
    ).count()
)

print(
    "Duplicate order IDs:",
    dashboard_df.count()
    - dashboard_df.select("order_id").distinct().count()
)

# COMMAND ----------

# ==========================================================
# M5 - STEP 2: SAVE DASHBOARD DATA
# ==========================================================

dashboard_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.zepto_dashboard_data")

print("Dashboard data saved successfully!")

# COMMAND ----------

# ==========================================================
# M5 - STEP 3: PREPARE DASHBOARD EXPORT
# ==========================================================

from pyspark.sql import functions as F

# Load saved dashboard table
dashboard_df = spark.table(
    "workspace.default.zepto_dashboard_data"
)

# Select only required fields
dashboard_export = dashboard_df.select(
    "order_id",
    "customer_id",
    "city",
    "hour_band",
    "hour",
    "order_week",
    "experiment_group",
    "gmv",
    "net_gmv",
    "refunded_gmv",
    "contribution_margin",
    "on_time",
    "since_launch"
)

# Keep orders since launch
dashboard_export = dashboard_export.filter(
    F.col("since_launch") == True
)

print("Dashboard export rows:", dashboard_export.count())

display(dashboard_export.limit(5))

# COMMAND ----------

# ==========================================================
# M5 - STEP 4: EXPORT DATA AS CSV
# ==========================================================

export_path = "/Volumes/manu2/default/zipto_data/dashboard_export"

(
    dashboard_export
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(export_path)
)

print("Dashboard CSV exported successfully!")