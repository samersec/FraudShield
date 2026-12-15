import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

val model = PipelineModel.load("hdfs://namenode:8020/fraudshield/models/best")

val cols = Seq("fraud_bool","income","name_email_similarity","prev_address_months_count",
  "current_address_months_count","customer_age","days_since_request","intended_balcon_amount",
  "payment_type","zip_count_4w","velocity_6h","velocity_24h","velocity_4w","bank_branch_count_8w",
  "date_of_birth_distinct_emails_4w","employment_status","credit_risk_score","email_is_free",
  "housing_status","phone_home_valid","phone_mobile_valid","bank_months_count","has_other_cards",
  "proposed_credit_limit","foreign_request","source","session_length_in_minutes","device_os",
  "keep_alive_session","device_distinct_emails_8w","device_fraud_count","month")
val strCols = Set("payment_type","employment_status","housing_status","source","device_os")
val missMinus1 = Set("prev_address_months_count","current_address_months_count","bank_months_count","device_distinct_emails_8w")
val missNeg = Set("intended_balcon_amount","session_length_in_minutes")

// flux Kafka : chaque message = une ligne CSV (32 colonnes)
val raw = spark.readStream.format("kafka")
  .option("kafka.bootstrap.servers", "kafka:9092")
  .option("subscribe", "transactions")
  .option("startingOffsets", "earliest")
  .option("maxOffsetsPerTrigger", "50")
  .load()

val p = col("p")
val exprs = cols.zipWithIndex.map { case (c, i) =>
  val v = p.getItem(i)
  if (strCols(c)) v.as(c)
  else if (missMinus1(c)) when(v.cast("double") === -1, lit(null).cast("double")).otherwise(v.cast("double")).as(c)
  else if (missNeg(c)) when(v.cast("double") < 0, lit(null).cast("double")).otherwise(v.cast("double")).as(c)
  else v.cast("double").as(c)
}
val events = raw.select(split(col("value").cast("string"), ",").as("p")).select(exprs: _*)

// meme pipeline que l'entrainement -> score de fraude -> decision
val scored = model.transform(events)
  .withColumn("p_fraude", vector_to_array(col("probability")).getItem(1))
  .withColumn("decision", when(col("p_fraude") >= 0.5, "ALERTE").otherwise("NORMAL"))
  .select(col("fraud_bool").as("vraie_etiquette"), round(col("p_fraude"), 3).as("p_fraude"),
          col("decision"), col("device_os"), col("velocity_6h"))

val query = scored.writeStream.outputMode("append").format("console")
  .option("truncate", "false").option("numRows", "25")
  .trigger(Trigger.ProcessingTime("5 seconds")).start()

query.awaitTermination(240000)   // 4 minutes de demo
query.stop()
sys.exit(0)
