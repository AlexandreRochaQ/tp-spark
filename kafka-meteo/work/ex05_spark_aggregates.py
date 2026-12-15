# Exercice 5 : fenêtre de 5 min glissant chaque minute, par ville/pays :
# nb d'alertes vent, chaleur, total + temp moyenne/min/max
# spark-submit ex05_spark_aggregates.py

from pyspark.sql import functions as F

from spark_common import CHECKPOINT_DIR, WEATHER_TRANSFORMED_SCHEMA, get_spark, is_alert, read_kafka_json

WINDOW = "5 minutes"
SLIDE = "1 minute"

spark = get_spark("ex05_aggregates")

weather = read_kafka_json(spark, "weather_transformed", WEATHER_TRANSFORMED_SCHEMA)

# 1 si alerte, 0 sinon : la somme donne le nombre d'alertes
wind_alert = F.when(is_alert(F.col("wind_alert_level")), 1).otherwise(0)
heat_alert = F.when(is_alert(F.col("heat_alert_level")), 1).otherwise(0)

aggregates = (
    weather
    .withWatermark("event_time", "2 minutes")  # tolère 2 min de retard
    .groupBy(F.window("event_time", WINDOW, SLIDE), "country", "city")
    .agg(
        F.count("*").alias("nb_messages"),
        F.sum(wind_alert).alias("wind_alerts"),
        F.sum(heat_alert).alias("heat_alerts"),
        F.sum(wind_alert + heat_alert).alias("total_alerts"),
        F.round(F.avg("temperature"), 2).alias("temp_avg"),
        F.min("temperature").alias("temp_min"),
        F.max("temperature").alias("temp_max"),
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "country", "city", "nb_messages",
        "wind_alerts", "heat_alerts", "total_alerts",
        "temp_avg", "temp_min", "temp_max",
    )
)

query = (
    aggregates.writeStream
    .outputMode("update")  # n'affiche que les fenêtres modifiées
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", f"{CHECKPOINT_DIR}/ex05_aggregates")
    .trigger(processingTime="30 seconds")
    .start()
)

print(f"Agrégats sur fenêtre de {WINDOW} (glissement {SLIDE}) démarrés (Ctrl+C pour arrêter)")
query.awaitTermination()

""" résultats (j'ai pas pu capturer un rempli):
    
    -------------------------------------------
Batch: 0
-------------------------------------------
+------------+----------+-------+----+-----------+-----------+-----------+------------+--------+--------+--------+
|window_start|window_end|country|city|nb_messages|wind_alerts|heat_alerts|total_alerts|temp_avg|temp_min|temp_max|
+------------+----------+-------+----+-----------+-----------+-----------+------------+--------+--------+--------+
+------------+----------+-------+----+-----------+-----------+-----------+------------+--------+--------+--------+
 """