import org.apache.spark.ml.{Pipeline, PipelineStage}
import org.apache.spark.ml.feature._
import org.apache.spark.ml.classification._
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.sql.functions._
import spark.implicits._

val numCols = Array("income","name_email_similarity","prev_address_months_count",
  "current_address_months_count","customer_age","days_since_request","intended_balcon_amount",
  "zip_count_4w","velocity_6h","velocity_24h","velocity_4w","bank_branch_count_8w",
  "date_of_birth_distinct_emails_4w","credit_risk_score","email_is_free","phone_home_valid",
  "phone_mobile_valid","bank_months_count","has_other_cards","proposed_credit_limit",
  "foreign_request","session_length_in_minutes","keep_alive_session",
  "device_distinct_emails_8w","device_fraud_count")
val catCols = Array("payment_type","employment_status","housing_status","source","device_os")

// echantillon (~30 %) pour que ca tourne vite ; poids x10 sur les fraudes (classe rare)
val base = spark.table("fraudshield.transactions_prepared")
  .select((Seq(col("fraud_bool").cast("double").as("label"), col("month")) ++
           numCols.map(c => col(c).cast("double").as(c)) ++
           catCols.map(c => col(c))): _*)
  .withColumn("w", when($"label" === 1.0, 10.0).otherwise(1.0))
  .sample(false, 0.3, 42)

// decoupage temporel : mois 0-5 = entrainement, mois 6-7 = test
val train = base.filter($"month" < 6).cache()
val test  = base.filter($"month" >= 6).cache()
println(s"train=${train.count} (fraudes=${train.filter($"label"===1.0).count}) test=${test.count} (fraudes=${test.filter($"label"===1.0).count})")

// preparation des features
val imputer = new Imputer().setInputCols(numCols).setOutputCols(numCols.map(_ + "_imp")).setStrategy("median")
val indexer = new StringIndexer().setInputCols(catCols).setOutputCols(catCols.map(_ + "_idx")).setHandleInvalid("keep")
val encoder = new OneHotEncoder().setInputCols(catCols.map(_ + "_idx")).setOutputCols(catCols.map(_ + "_vec")).setHandleInvalid("keep")
val assembler = new VectorAssembler().setInputCols(numCols.map(_ + "_imp") ++ catCols.map(_ + "_vec")).setOutputCol("features")
val prep: Array[PipelineStage] = Array(imputer, indexer, encoder, assembler)

val models: Seq[(String, PipelineStage)] = Seq(
  "LogisticRegression" -> new LogisticRegression().setLabelCol("label").setFeaturesCol("features").setWeightCol("w").setMaxIter(50),
  "RandomForest"       -> new RandomForestClassifier().setLabelCol("label").setFeaturesCol("features").setWeightCol("w").setNumTrees(50).setMaxDepth(8),
  "GBT"                -> new GBTClassifier().setLabelCol("label").setFeaturesCol("features").setWeightCol("w").setMaxIter(30).setMaxDepth(5)
)

val evROC = new BinaryClassificationEvaluator().setLabelCol("label").setMetricName("areaUnderROC")
val evPR  = new BinaryClassificationEvaluator().setLabelCol("label").setMetricName("areaUnderPR")

val results = models.map { case (name, clf) =>
  val t0 = System.currentTimeMillis
  val model = new Pipeline().setStages(prep :+ clf).fit(train)
  val pred = model.transform(test).cache()
  val tp = pred.filter($"label" === 1.0 && $"prediction" === 1.0).count.toDouble
  val fn = pred.filter($"label" === 1.0 && $"prediction" === 0.0).count.toDouble
  val fp = pred.filter($"label" === 0.0 && $"prediction" === 1.0).count.toDouble
  val recall = if (tp + fn > 0) tp / (tp + fn) else 0.0
  val precision = if (tp + fp > 0) tp / (tp + fp) else 0.0
  val roc = evROC.evaluate(pred)
  val pr = evPR.evaluate(pred)
  val sec = (System.currentTimeMillis - t0) / 1000
  println(f"$name%-20s AUC-ROC=$roc%.4f  AUC-PR=$pr%.4f  recall=$recall%.4f  precision=$precision%.4f  (${sec}s)")
  pred.unpersist()
  (name, model, roc, pr, recall, precision)
}

// meilleur modele = meilleur AUC-PR (adapte aux classes desequilibrees)
val best = results.maxBy(_._4)
println(s">>> Meilleur modele : ${best._1}")
best._2.write.overwrite().save("hdfs://namenode:8020/fraudshield/models/best")

results.map(r => (r._1, r._3, r._4, r._5, r._6))
  .toDF("modele", "auc_roc", "auc_pr", "recall_fraude", "precision_fraude")
  .write.mode("overwrite")
  .option("path", "hdfs://namenode:8020/fraudshield/spark/model_metrics")
  .saveAsTable("fraudshield.model_metrics")

sys.exit(0)
