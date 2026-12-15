
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("FraudShield-Undersampling") \
    .getOrCreate()

# 1. Lire les données originales depuis HDFS
df = spark.read.csv(
    "hdfs://namenode:8020/fraudshield/raw/Base.csv",
    header=True,
    inferSchema=True
)

print("===== ORIGINAL DATASET =====")
print("Total:", df.count())

# 2. Diviser les données : 80% train, 20% test
train, test = df.randomSplit([0.8, 0.2], seed=42)

# 3. Compter les classes dans train
fraud_count = train.filter("fraud_bool = 1").count()
normal_count = train.filter("fraud_bool = 0").count()

print("\n===== BEFORE UNDERSAMPLING =====")
print("Fraud:", fraud_count)
print("Normal:", normal_count)

# 4. Calculer le taux d'échantillonnage
normal_fraction = min(1.0, (10.0 * fraud_count) / normal_count)

# 5. Conserver toutes les fraudes et échantillonner les normales
train_balanced = train.sampleBy(
    "fraud_bool",
    fractions={
        0: normal_fraction,
        1: 1.0
    },
    seed=42
)

# 6. Vérifier le résultat
print("\n===== TRAIN AFTER UNDERSAMPLING =====")
train_balanced.groupBy("fraud_bool").count().show()

print("\n===== TEST - ORIGINAL DISTRIBUTION =====")
test.groupBy("fraud_bool").count().show()

# 7. Sauvegarder les deux datasets dans HDFS
train_balanced.write \
    .mode("errorifexists") \
    .parquet("/fraudshield/processed/spark/ml/train_undersampled")

test.write \
    .mode("errorifexists") \
    .parquet("/fraudshield/processed/spark/ml/test_original")

print("\nDatasets saved successfully!")

spark.stop()
