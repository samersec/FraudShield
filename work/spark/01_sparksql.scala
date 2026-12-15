spark.sql("USE fraudshield")

// 1) taux de fraude global
spark.sql("""SELECT COUNT(*) AS nb, SUM(fraud_bool) AS nb_fraudes,
             ROUND(100.0*SUM(fraud_bool)/COUNT(*),2) AS taux_pct
             FROM transactions_prepared""").show()

// 2) jointure : risque "appareil" (issu de l'analyse Pig) rapporte a chaque demande
spark.sql("""SELECT t.fraud_bool, COUNT(*) AS nb,
             ROUND(AVG(d.taux_fraude_pct),2) AS risque_appareil_moyen_pct
             FROM transactions_prepared t
             JOIN device_fraud d
               ON t.device_os = d.device_os AND t.keep_alive_session = d.keep_alive_session
             GROUP BY t.fraud_bool""").show()

// 3) lecture des analyses Identity et Velocity
spark.sql("SELECT * FROM identity_fraud ORDER BY taux_fraude_pct DESC LIMIT 5").show()
spark.sql("SELECT * FROM velocity_fraud ORDER BY v6h_min").show()

sys.exit(0)
