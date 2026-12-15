from pyspark.sql.functions import lit, max
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round as spark_round

# =====================================================
# FRAUDSHIELD - FRAUD DECISION SUPPORT
# Apache Spark 3.5.1
# =====================================================

# 1. Create Spark session with Hive support
spark = (
    SparkSession.builder
    .appName("FraudShield_Decision_Support")
    .enableHiveSupport()
    .getOrCreate()
)

# 2. Select FraudShield database
spark.sql("USE fraudshield")

print("\n===== FRAUDSHIELD DECISION SUPPORT =====")

# 3. Read the five Hive analysis tables
tables = [
    "device_fraud_analysis",
    "identity_fraud_analysis",
    "velocity_fraud_analysis",
    "behavior_profile_analysis",
    "identity_activity_patterns"
]

dataframes = {}

for table in tables:
    df = spark.table(table)
    dataframes[table] = df

    print(f"\n===== {table.upper()} =====")
    df.show(truncate=False)

# 4. Combine the fraud rates from all analyses
device = dataframes["device_fraud_analysis"].select(
    col("category").alias("category"),
    spark_round(col("fraud_rate_pct"), 2).alias("fraud_rate_pct")
).withColumn("analysis_type", lit("Device"))

identity = dataframes["identity_fraud_analysis"].select(
    col("category").alias("category"),
    spark_round(col("fraud_rate_pct"), 2).alias("fraud_rate_pct")
).withColumn("analysis_type", lit("Identity"))

velocity = dataframes["velocity_fraud_analysis"].select(
    col("category").alias("category"),
    spark_round(col("fraud_rate_pct"), 2).alias("fraud_rate_pct")
).withColumn("analysis_type", lit("Velocity"))

behavior = dataframes["behavior_profile_analysis"].select(
    col("device_emails").cast("string").alias("category"),
    spark_round(col("fraud_rate_pct"), 2).alias("fraud_rate_pct")
).withColumn("analysis_type", lit("Behavior"))

identity_activity = dataframes["identity_activity_patterns"].select(
    col("category_1").alias("category"),
    spark_round(col("fraud_rate_pct"), 2).alias("fraud_rate_pct")
).withColumn("analysis_type", lit("Identity_Activity"))

# 5. Union all analysis results
all_results = (
    device
    .unionByName(identity)
    .unionByName(velocity)
    .unionByName(behavior)
    .unionByName(identity_activity)
)

print("\n===== COMBINED FRAUD RATE ANALYSIS =====")

all_results.orderBy(
    col("fraud_rate_pct").desc()
).show(50, truncate=False)

# 6. Identify the highest fraud rate in each analysis
print("\n===== HIGHEST FRAUD RATE BY ANALYSIS =====")

highest_rates = (
    all_results
    .groupBy("analysis_type")
    .agg(
        spark_round(
            max(col("fraud_rate_pct")), 2
        ).alias("highest_fraud_rate_pct")
    )
    .orderBy(col("highest_fraud_rate_pct").desc())
)

highest_rates.show(truncate=False)

# 7. Save combined results in HDFS
output_path = "/fraudshield/processed/spark/fraud_decision_support"

all_results.write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(output_path)

print(f"\nResults saved to HDFS: {output_path}")

# 8. Stop Spark
spark.stop()
