# Exercice 4 : weather_stream -> weather_transformed (vent en m/s + niveaux d'alerte)
# spark-submit ex04_spark_transform.py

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

""" résultats : 
    
    -------------------------------------------
Batch: 0
-------------------------------------------
+-----------------------+-------+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
|event_time             |city   |country|latitude|longitude|temperature|windspeed|weathercode|wind_alert_level|heat_alert_level|
+-----------------------+-------+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
|2026-12-15 10:53:49.454|Unknown|Unknown|48.8566 |2.3522   |11.6       |2.72     |3          |level_0         |level_0         |
|2026-12-15 10:54:19.805|Unknown|Unknown|48.8566 |2.3522   |11.6       |2.72     |3          |level_0         |level_0         |
|2026-12-15 10:54:29.923|Unknown|Unknown|48.8566 |2.3522   |11.6       |2.72     |3          |level_0         |level_0         |
|2026-12-15 10:54:50.16 |Unknown|Unknown|48.8566 |2.3522   |11.6       |2.72     |3          |level_0         |level_0         |
|2026-12-15 10:55:42.509|Madrid |Spain  |40.4165 |-3.70256 |5.4        |0.81     |0          |level_0         |level_0         |
|2026-12-15 10:58:35.128|Unknown|Unknown|48.8566 |2.3522   |11.6       |2.72     |3          |level_0         |level_0         |
|2026-12-15 11:00:32.288|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:00:42.439|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:00:52.56 |Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:01:02.68 |Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:01:12.805|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:01:22.928|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:01:33.045|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:01:43.172|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:01:53.295|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:02:03.409|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:02:13.532|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:02:23.649|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:02:33.789|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
|2026-12-15 11:02:43.908|Madrid |Spain  |40.4165 |-3.70256 |6.1        |0.81     |0          |level_0         |level_0         |
+-----------------------+-------+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
only showing top 20 rows

-------------------------------------------
Batch: 1
-------------------------------------------
+-----------------------+------+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
|event_time             |city  |country|latitude|longitude|temperature|windspeed|weathercode|wind_alert_level|heat_alert_level|
+-----------------------+------+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
|2026-12-15 11:20:19.184|Madrid|Spain  |40.4165 |-3.70256 |6.7        |0.81     |0          |level_0         |level_0         |
+-----------------------+------+-------+--------+---------+-----------+---------+-----------+----------------+----------------+

-------------------------------------------
Batch: 2
-------------------------------------------
+-----------------------+-----+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
|event_time             |city |country|latitude|longitude|temperature|windspeed|weathercode|wind_alert_level|heat_alert_level|
+-----------------------+-----+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
|2026-12-15 11:20:26.711|Paris|France |48.85341|2.3488   |11.8       |2.92     |3          |level_0         |level_0         |
+-----------------------+-----+-------+--------+---------+-----------+---------+-----------+----------------+----------------+

-------------------------------------------
Batch: 3
-------------------------------------------
+-----------------------+------+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
|event_time             |city  |country|latitude|longitude|temperature|windspeed|weathercode|wind_alert_level|heat_alert_level|
+-----------------------+------+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
|2026-12-15 11:20:29.297|Madrid|Spain  |40.4165 |-3.70256 |6.7        |0.81     |0          |level_0         |level_0         |
+-----------------------+------+-------+--------+---------+-----------+---------+-----------+----------------+----------------+
 """