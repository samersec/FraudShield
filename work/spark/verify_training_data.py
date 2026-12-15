
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("FraudShield-Verify-Training-Data") \
    .getOrCreate()

train = spark.read.parquet(
    "hdfs://namenode:8020/fraudshield/processed/spark/ml/train_undersampled"
)

test = spark.read.parquet(
    "hdfs://namenode:8020/fraudshield/processed/spark/ml/test_original"
)

print("===== TRAIN DATASET =====")
print("Total:", train.count())
train.groupBy("fraud_bool").count().show()

print("===== TEST DATASET =====")
print("Total:", test.count())
test.groupBy("fraud_bool").count().show()

spark.stop()
