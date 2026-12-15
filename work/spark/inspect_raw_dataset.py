
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("FraudShield-Raw-Inspection") \
    .getOrCreate()

# Lire directement le fichier original depuis HDFS
df = spark.read.csv(
    "hdfs://namenode:8020/fraudshield/raw/Base.csv",
    header=True,
    inferSchema=True
)

print("\n===== DATASET SCHEMA =====")
df.printSchema()

print("\n===== TOTAL ROWS =====")
print(df.count())

print("\n===== FRAUD DISTRIBUTION =====")
df.groupBy("fraud_bool").count().show()

print("\n===== FIRST 5 ROWS =====")
df.show(5, truncate=False)

spark.stop()
