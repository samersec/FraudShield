
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("FraudShield-Full-Training-Data") \
    .getOrCreate()

df = spark.read.csv(
    "hdfs://namenode:8020/fraudshield/raw/Base.csv",
    header=True,
    inferSchema=True
)

train, test = df.randomSplit([0.8, 0.2], seed=42)

train.write \
    .mode("errorifexists") \
    .parquet(
        "hdfs://namenode:8020/fraudshield/processed/spark/ml/train_full"
    )

print("Full training dataset saved!")
print("Total training rows:", train.count())

spark.stop()
