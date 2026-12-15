"""Exercice 4 : transformation du flux weather_stream et détection d'alertes (Spark Streaming).

Lit weather_stream, ajoute event_time, convertit le vent en m/s, calcule
wind_alert_level / heat_alert_level et écrit le résultat dans weather_transformed.

Usage : spark-submit ex04_spark_transform.py
"""
from pyspark.sql import functions as F

from spark_common import (
    CHECKPOINT_DIR, KAFKA_SERVERS, WEATHER_STREAM_SCHEMA,
    get_spark, heat_alert_level, read_kafka_json, wind_alert_level,
)

spark = get_spark("ex04_transform")

weather = read_kafka_json(spark, "weather_stream", WEATHER_STREAM_SCHEMA, starting_offsets="earliest")

transformed = (
    weather
    # On ignore les messages qui ne sont pas des mesures (ex : {"msg": "Hello Kafka"})
    .filter(F.col("temperature").isNotNull() & F.col("windspeed").isNotNull())
    # event_time = heure de réception du message. Open-Meteo ne met à jour sa mesure
    # que toutes les 15 min : son champ 'time' ne suffirait pas pour des fenêtres de 1 min.
    .withColumn("event_time", F.col("kafka_timestamp"))
    # Les producteurs de l'exercice 3 n'envoient ni ville ni pays
    .withColumn("city", F.coalesce("city", F.lit("Unknown")))
    .withColumn("country", F.coalesce("country", F.lit("Unknown")))
    # Open-Meteo donne le vent en km/h, les seuils sont en m/s
    .withColumn("windspeed", F.round(F.col("windspeed") / 3.6, 2))
    .withColumn("wind_alert_level", wind_alert_level(F.col("windspeed")))
    .withColumn("heat_alert_level", heat_alert_level(F.col("temperature")))
    .select(
        "event_time", "city", "country", "latitude", "longitude",
        "temperature", "windspeed", "weathercode",
        "wind_alert_level", "heat_alert_level",
    )
)

query = (
    transformed
    .select(
        F.col("city").alias("key"),  # même ville -> même partition
        F.to_json(F.struct("*")).alias("value"),
    )
    .writeStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("topic", "weather_transformed")
    .option("checkpointLocation", f"{CHECKPOINT_DIR}/ex04_transform")
    .start()
)

# Affichage console en parallèle, pour vérifier
debug = transformed.writeStream.format("console").option("truncate", "false").start()

print("Streaming weather_stream -> weather_transformed démarré (Ctrl+C pour arrêter)")
query.awaitTermination()
