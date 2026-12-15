
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import (
    Imputer, StringIndexer, OneHotEncoder, VectorAssembler
)
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.functions import vector_to_array
from pyspark.ml.evaluation import BinaryClassificationEvaluator

# ==========================================================
# 1. INITIALISATION
# ==========================================================

spark = SparkSession.builder \
    .appName("FraudShield-Threshold-Optimization") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.default.parallelism", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

DATA_PATH = "hdfs://namenode:8020/fraudshield/raw/Base.csv"

MODEL_WEIGHTED = "hdfs://namenode:8020/fraudshield/models/logistic_regression_weighted"
MODEL_UNDERSAMPLED = "hdfs://namenode:8020/fraudshield/models/logistic_regression_undersampled"

# ==========================================================
# 2. DATA SPLIT : TRAIN / VALIDATION / TEST
# ==========================================================

df = spark.read.csv(
    DATA_PATH,
    header=True,
    inferSchema=True
)

df = df.withColumn("fraud_bool", F.col("fraud_bool").cast("double"))

train_full, test = df.randomSplit([0.8, 0.2], seed=42)

train_data, validation = train_full.randomSplit(
    [0.8, 0.2], seed=43
)

fraud_count = train_data.filter(F.col("fraud_bool") == 1).count()
normal_count = train_data.filter(F.col("fraud_bool") == 0).count()

print("\n===== DATA SPLIT =====")
print("Training:", train_data.count())
print("Validation:", validation.count())
print("Test:", test.count())
print("Training fraud:", fraud_count)
print("Training normal:", normal_count)

# ==========================================================
# 3. UNDERSAMPLING 10:1
# ==========================================================

sampling_fraction = min(
    1.0, (10.0 * fraud_count) / normal_count
)

fraud_rows = train_data.filter(F.col("fraud_bool") == 1)

normal_rows = train_data.filter(
    F.col("fraud_bool") == 0
).sample(False, sampling_fraction, seed=42)

train_under = fraud_rows.unionByName(normal_rows)

print("\n===== UNDERSAMPLED TRAIN =====")
train_under.groupBy("fraud_bool").count().show()

# ==========================================================
# 4. PREPROCESSING
# ==========================================================

categorical_cols = [
    "payment_type",
    "employment_status",
    "housing_status",
    "source",
    "device_os"
]

categorical_cols = [
    c for c in categorical_cols if c in df.columns
]

numeric_cols = [
    field.name
    for field in df.schema.fields
    if field.name != "fraud_bool"
    and field.name not in categorical_cols
    and field.dataType.typeName() in [
        "integer", "long", "double", "float"
    ]
]

imputed_cols = [c + "_imputed" for c in numeric_cols]
indexed_cols = [c + "_indexed" for c in categorical_cols]
encoded_cols = [c + "_encoded" for c in categorical_cols]

stages = []

if numeric_cols:
    stages.append(
        Imputer(
            inputCols=numeric_cols,
            outputCols=imputed_cols,
            strategy="median"
        )
    )

for source_col, indexed_col in zip(
    categorical_cols, indexed_cols
):
    stages.append(
        StringIndexer(
            inputCol=source_col,
            outputCol=indexed_col,
            handleInvalid="keep"
        )
    )

if categorical_cols:
    stages.append(
        OneHotEncoder(
            inputCols=indexed_cols,
            outputCols=encoded_cols,
            handleInvalid="keep"
        )
    )

stages.append(
    VectorAssembler(
        inputCols=imputed_cols + encoded_cols,
        outputCol="features",
        handleInvalid="keep"
    )
)

preprocessing_model = Pipeline(stages=stages).fit(train_data)

train_features = preprocessing_model.transform(train_data)
under_features = preprocessing_model.transform(train_under)
validation_features = preprocessing_model.transform(validation)
test_features = preprocessing_model.transform(test)

# ==========================================================
# 5. MODELE A : CLASS WEIGHTING
# ==========================================================

fraud_weight = normal_count / fraud_count

weighted_train = train_features.withColumn(
    "class_weight",
    F.when(
        F.col("fraud_bool") == 1,
        F.lit(fraud_weight)
    ).otherwise(F.lit(1.0))
)

lr_weighted = LogisticRegression(
    labelCol="fraud_bool",
    featuresCol="features",
    weightCol="class_weight",
    maxIter=30,
    regParam=0.01
)

weighted_model = lr_weighted.fit(weighted_train)

print("\n===== CLASS WEIGHTING TRAINED =====")

del weighted_train
del train_features

# ==========================================================
# 6. MODELE B : UNDERSAMPLING
# ==========================================================

lr_under = LogisticRegression(
    labelCol="fraud_bool",
    featuresCol="features",
    maxIter=30,
    regParam=0.01
)

undersampled_model = lr_under.fit(under_features)

print("\n===== UNDERSAMPLING TRAINED =====")

del under_features
del train_under
del fraud_rows
del normal_rows

# ==========================================================
# 7. PREPARATION DES SCORES
# ==========================================================

weighted_validation = weighted_model.transform(
    validation_features
).withColumn(
    "fraud_score",
    vector_to_array("probability")[1]
)

under_validation = undersampled_model.transform(
    validation_features
).withColumn(
    "fraud_score",
    vector_to_array("probability")[1]
)

# ==========================================================
# 8. OPTIMISATION DU SEUIL
# ==========================================================

thresholds = [
    round(x * 0.05, 2)
    for x in range(1, 20)
]


def calculate_metrics(predictions, threshold):

    results = predictions.agg(
        F.sum(
            F.when(
                (F.col("fraud_bool") == 1) &
                (F.col("fraud_score") >= threshold), 1
            ).otherwise(0)
        ).alias("tp"),

        F.sum(
            F.when(
                (F.col("fraud_bool") == 0) &
                (F.col("fraud_score") >= threshold), 1
            ).otherwise(0)
        ).alias("fp"),

        F.sum(
            F.when(
                (F.col("fraud_bool") == 1) &
                (F.col("fraud_score") < threshold), 1
            ).otherwise(0)
        ).alias("fn")
    ).first()

    tp = results["tp"] or 0
    fp = results["fp"] or 0
    fn = results["fn"] or 0

    precision = tp / (tp + fp) if tp + fp else 0
    recall = tp / (tp + fn) if tp + fn else 0

    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0
    )

    return {
        "threshold": threshold,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "precision": precision,
        "recall": recall,
        "f1": f1
    }


def find_best_threshold(predictions, model_name):

    results = []

    for threshold in thresholds:
        metrics = calculate_metrics(
            predictions, threshold
        )
        results.append(metrics)

    best = max(results, key=lambda x: x["f1"])

    print(f"\n===== {model_name} THRESHOLD RESULTS =====")
    print("Threshold | Precision | Recall | F1")

    for result in results:
        print(
            f"{result['threshold']:.2f}      | "
            f"{result['precision']:.4f}    | "
            f"{result['recall']:.4f} | "
            f"{result['f1']:.4f}"
        )

    print("\nBEST THRESHOLD:", best["threshold"])
    print("BEST F1:", round(best["f1"], 4))

    return best["threshold"]


weighted_threshold = find_best_threshold(
    weighted_validation, "CLASS WEIGHTING"
)

under_threshold = find_best_threshold(
    under_validation, "UNDERSAMPLING 10:1"
)

del weighted_validation
del under_validation
del validation_features

# ==========================================================
# 9. EVALUATION FINALE SUR LE TEST ORIGINAL
# ==========================================================

evaluator_roc = BinaryClassificationEvaluator(
    labelCol="fraud_bool",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderROC"
)

evaluator_pr = BinaryClassificationEvaluator(
    labelCol="fraud_bool",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderPR"
)


def final_evaluation(model, threshold, name):

    predictions = model.transform(test_features).withColumn(
        "fraud_score",
        vector_to_array("probability")[1]
    )

    metrics = calculate_metrics(predictions, threshold)

    print(f"\n===== FINAL TEST : {name} =====")
    print("Threshold:", threshold)
    print("TP:", metrics["tp"])
    print("FP:", metrics["fp"])
    print("FN:", metrics["fn"])
    print(f"Precision: {metrics['precision']:.4f}")
    print(f"Recall:    {metrics['recall']:.4f}")
    print(f"F1-score:  {metrics['f1']:.4f}")
    print(f"ROC-AUC:   {evaluator_roc.evaluate(predictions):.4f}")
    print(f"PR-AUC:    {evaluator_pr.evaluate(predictions):.4f}")


final_evaluation(
    weighted_model,
    weighted_threshold,
    "CLASS WEIGHTING"
)

final_evaluation(
    undersampled_model,
    under_threshold,
    "UNDERSAMPLING 10:1"
)

# ==========================================================
# 10. SAUVEGARDE DES MODELES
# ==========================================================

weighted_pipeline = PipelineModel(
    stages=preprocessing_model.stages + [weighted_model]
)

undersampled_pipeline = PipelineModel(
    stages=preprocessing_model.stages + [undersampled_model]
)

weighted_pipeline.write().overwrite().save(MODEL_WEIGHTED)

undersampled_pipeline.write().overwrite().save(MODEL_UNDERSAMPLED)

print("\n===== MODELS SAVED =====")
print("Weighted threshold:", weighted_threshold)
print("Undersampled threshold:", under_threshold)
print("Weighted model:", MODEL_WEIGHTED)
print("Undersampled model:", MODEL_UNDERSAMPLED)

print("\n===== FRAUDSHIELD FINISHED =====")

spark.stop()
