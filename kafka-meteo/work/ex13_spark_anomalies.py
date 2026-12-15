"""Exercice 13 : détection d'anomalies climatiques, Batch vs Speed (Spark Streaming).

Speed layer : mesures temps réel du topic weather_transformed.
Batch layer : profils saisonniers enrichis de HDFS (exercice 12).
Jointure sur la clé {country, city, month}, puis 3 règles :
  - température : |temp_realtime - temp_mean| > 5 °C        -> heat_wave / cold_wave
  - vent        : windspeed > wind_mean + 2 * wind_std       -> wind_storm
  - alertes     : alerte level_1/2 alors que la probabilité
                  historique d'alerte du mois est < 5 %       -> unexpected_alert

Les anomalies sont :
  - publiées dans le topic Kafka weather_anomalies
  - sauvegardées dans HDFS : /hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json

Usage : spark-submit ex13_spark_anomalies.py
"""
import json

from pyspark.sql import functions as F

from common import city_dir, write_json_lines
from spark_common import (
    CHECKPOINT_DIR, HDFS_URI, KAFKA_SERVERS, WEATHER_TRANSFORMED_SCHEMA,
    get_spark, is_alert, read_kafka_json,
)

TEMP_THRESHOLD = 5.0          # °C
WIND_STD_FACTOR = 2           # nombre d'écarts-types
ALERT_PROBABILITY_MIN = 0.05  # en dessous, une alerte est jugée inhabituelle

spark = get_spark("ex13_anomalies")

# ---------- Batch : profils saisonniers (on garde la version la plus récente de chaque ville) ----------
profiles = spark.read.json(f"{HDFS_URI}/hdfs-data/*/*/seasonal_profile_enriched/*/profile.json")
latest_year = profiles.groupBy("country", "city").agg(F.max("profile_year").alias("profile_year"))
reference = (
    profiles.join(latest_year, ["country", "city", "profile_year"])
    .select("country", "city", "month", "temp_mean", "wind_mean", "wind_std", "alert_probability")
)

# ---------- Speed : flux temps réel ----------
realtime = (
    read_kafka_json(spark, "weather_transformed", WEATHER_TRANSFORMED_SCHEMA)
    .withColumn("month", F.month("event_time"))
)

# ---------- Jointure Batch vs Speed ----------
joined = realtime.join(reference, ["country", "city", "month"])


def anomaly(df, variable, observed, expected, anomaly_type):
    """Met une anomalie au format commun du topic weather_anomalies."""
    return df.select(
        "city", "country", "event_time",
        F.lit(variable).alias("variable"),
        F.round(observed, 2).cast("double").alias("observed_value"),
        F.round(expected, 2).cast("double").alias("expected_value"),
        anomaly_type.alias("anomaly_type"),
        F.lit(True).alias("is_anomaly"),
    )


# Température
temp_gap = F.col("temperature") - F.col("temp_mean")
temperature_anomalies = anomaly(
    joined.filter(F.abs(temp_gap) > TEMP_THRESHOLD),
    "temperature", F.col("temperature"), F.col("temp_mean"),
    F.when(temp_gap > 0, "heat_wave").otherwise("cold_wave"),
)

# Vent
wind_limit = F.col("wind_mean") + WIND_STD_FACTOR * F.col("wind_std")
wind_anomalies = anomaly(
    joined.filter(F.col("windspeed") > wind_limit),
    "windspeed", F.col("windspeed"), F.col("wind_mean"),
    F.lit("wind_storm"),
)

# Alertes : observée = 1 (une alerte a lieu), attendue = probabilité historique
has_alert = is_alert(F.col("wind_alert_level")) | is_alert(F.col("heat_alert_level"))
alert_anomalies = anomaly(
    joined.filter(has_alert & (F.col("alert_probability") < ALERT_PROBABILITY_MIN)),
    "alert", F.lit(1.0), F.col("alert_probability"),
    F.lit("unexpected_alert"),
)

anomalies = temperature_anomalies.unionByName(wind_anomalies).unionByName(alert_anomalies)


# ---------- Publication : Kafka + HDFS à chaque micro-batch ----------
def publish(batch_df, batch_id):
    rows = [json.loads(line) for line in batch_df.toJSON().collect()]
    if not rows:
        return

    # 1. Kafka
    (
        batch_df.select(F.col("city").alias("key"), F.to_json(F.struct("*")).alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("topic", "weather_anomalies")
        .save()
    )

    # 2. HDFS : /hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json
    files = {}
    for row in rows:
        year, month = row["event_time"][:4], row["event_time"][5:7]
        path = f"{city_dir(row['country'], row['city'])}/anomalies/{year}/{month}/anomalies.json"
        files.setdefault(path, []).append(row)
    for path, path_rows in files.items():
        write_json_lines(path, path_rows, append=True)

    print(f"Batch {batch_id} : {len(rows)} anomalie(s)")
    for row in rows:
        print("  ", row)


query = (
    anomalies.writeStream
    .foreachBatch(publish)
    .option("checkpointLocation", f"{CHECKPOINT_DIR}/ex13_anomalies")
    .start()
)

print("Détection d'anomalies démarrée (Ctrl+C pour arrêter)")
query.awaitTermination()
