from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, current_timestamp, struct, to_json
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

KAFKA_BOOTSTRAP = "kafka:9092"
REQUEST_TOPIC = "fraud-applications"
RESULT_TOPIC = "fraud-results"
MODEL_PATH = (
    "hdfs://namenode:8020/fraudshield/models/"
    "logistic_regression_weighted"
)
THRESHOLD = 0.90

spark = (
    SparkSession.builder
    .appName("FraudShield-Streaming-Consumer")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("Loading FraudShield model...")
model = PipelineModel.load(MODEL_PATH)
print("Model loaded successfully.")

schema = StructType([
    StructField("request_id", StringType(), True),
    StructField("income", DoubleType(), True),
    StructField("name_email_similarity", DoubleType(), True),
    StructField("prev_address_months_count", IntegerType(), True),
    StructField("current_address_months_count", IntegerType(), True),
    StructField("customer_age", IntegerType(), True),
    StructField("days_since_request", DoubleType(), True),
    StructField("intended_balcon_amount", DoubleType(), True),
    StructField("payment_type", StringType(), True),
    StructField("zip_count_4w", IntegerType(), True),
    StructField("velocity_6h", DoubleType(), True),
    StructField("velocity_24h", DoubleType(), True),
    StructField("velocity_4w", DoubleType(), True),
    StructField("bank_branch_count_8w", IntegerType(), True),
    StructField("date_of_birth_distinct_emails_4w", IntegerType(), True),
    StructField("employment_status", StringType(), True),
    StructField("credit_risk_score", IntegerType(), True),
    StructField("email_is_free", IntegerType(), True),
    StructField("housing_status", StringType(), True),
    StructField("phone_home_valid", IntegerType(), True),
    StructField("phone_mobile_valid", IntegerType(), True),
    StructField("bank_months_count", IntegerType(), True),
    StructField("has_other_cards", IntegerType(), True),
    StructField("proposed_credit_limit", DoubleType(), True),
    StructField("foreign_request", IntegerType(), True),
    StructField("source", StringType(), True),
    StructField("session_length_in_minutes", DoubleType(), True),
    StructField("device_os", StringType(), True),
    StructField("keep_alive_session", IntegerType(), True),
    StructField("device_distinct_emails_8w", IntegerType(), True),
    StructField("device_fraud_count", IntegerType(), True),
    StructField("month", IntegerType(), True),
])

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", REQUEST_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

applications = (
    kafka_stream
    .selectExpr("CAST(value AS STRING) AS json_data")
    .select(from_json(col("json_data"), schema).alias("data"))
    .select("data.*")
    .filter(col("request_id").isNotNull() & col("income").isNotNull())
)

predictions = model.transform(applications)

results = (
    predictions
    .withColumn("fraud_probability", vector_to_array(col("probability"))[1])
    .withColumn(
        "decision",
        when(col("fraud_probability") >= THRESHOLD, "Fraud").otherwise("Normal")
    )
    .withColumn("prediction_time", current_timestamp())
    .select("request_id", "fraud_probability", "decision", "prediction_time")
)

# Kafka expects a string/binary value column. Each response carries its request_id.
kafka_results = results.select(
    to_json(
        struct(
            col("request_id"),
            col("fraud_probability"),
            col("decision"),
            col("prediction_time"),
        )
    ).alias("value")
)

query = (
    kafka_results.writeStream
    .format("kafka")
    .outputMode("append")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("topic", RESULT_TOPIC)
    .option("checkpointLocation", "/tmp/fraudshield-kafka-results-checkpoint")
    .start()
)

print("FraudShield Streaming Consumer is running.")
print(f"Listening on {REQUEST_TOPIC}; returning predictions to {RESULT_TOPIC}.")
query.awaitTermination()
