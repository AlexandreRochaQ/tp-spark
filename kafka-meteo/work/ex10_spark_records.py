# Exercice 10 : records par ville (jour le plus chaud/froid, plus forte rafale, mois le plus pluvieux)
# -> topic weather_records + HDFS .../weather_records/records.json
# spark-submit ex10_spark_records.py

import json

from pyspark.sql import functions as F

from common import city_dir, write_json_lines
from spark_common import KAFKA_SERVERS, get_spark, read_history

spark = get_spark("ex10_records")
history = read_history(spark)

# Températures max / min de chaque jour
daily = (
    history.groupBy("country", "city", F.to_date("time").alias("day"))
    .agg(F.max("temperature_2m").alias("temp_max"), F.min("temperature_2m").alias("temp_min"))
)
day_records = daily.groupBy("country", "city").agg(
    F.max("temp_max").alias("hottest_temp"),
    F.max_by("day", "temp_max").alias("hottest_day"),    # le jour où temp_max est la plus grande
    F.min("temp_min").alias("coldest_temp"),
    F.min_by("day", "temp_min").alias("coldest_day"),
)

# Rafale la plus forte
gust_records = history.groupBy("country", "city").agg(
    F.max("wind_gusts_10m").alias("max_gust_ms"),
    F.max_by("time", "wind_gusts_10m").alias("max_gust_time"),
)

# Mois le plus pluvieux (cumul des précipitations sur le mois)
monthly_rain = (
    history.groupBy("country", "city", F.date_format("time", "yyyy-MM").alias("month"))
    .agg(F.round(F.sum("precipitation"), 1).alias("precipitation_mm"))
)
rain_records = monthly_rain.groupBy("country", "city").agg(
    F.max("precipitation_mm").alias("rainiest_month_mm"),
    F.max_by("month", "precipitation_mm").alias("rainiest_month"),
)

records = day_records.join(gust_records, ["country", "city"]).join(rain_records, ["country", "city"])
records.show(truncate=False)

# 1. Kafka : un message JSON par ville
(
    records.select(F.col("city").alias("key"), F.to_json(F.struct("*")).alias("value"))
    .write.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("topic", "weather_records")
    .save()
)
print("Records envoyés dans le topic 'weather_records'")

# 2. HDFS : un fichier par ville (peu de lignes, on les ramène sur le driver)
for line in records.toJSON().collect():
    record = json.loads(line)
    path = f"{city_dir(record['country'], record['city'])}/weather_records/records.json"
    write_json_lines(path, [record])
    print("Sauvegardé :", path)

spark.stop()

""" résultats : 
    
    +-------+------+------------+-----------+------------+-----------+-----------+-------------------+-----------------+--------------+
|country|city  |hottest_temp|hottest_day|coldest_temp|coldest_day|max_gust_ms|max_gust_time      |rainiest_month_mm|rainiest_month|
+-------+------+------------+-----------+------------+-----------+-----------+-------------------+-----------------+--------------+
|Spain  |Madrid|41.5        |2021-08-13 |-11.1       |2021-01-14 |26.2       |2019-12-20 02:00:00|238.0            |2025-03       |
|France |Paris |40.7        |2019-07-25 |-10.2       |2018-02-08 |28.8       |2018-01-03 04:00:00|162.8            |2025-07       |
+-------+------+------------+-----------+------------+-----------+-----------+-------------------+-----------------+--------------+

Records envoyés dans le topic 'weather_records'
Sauvegardé : /hdfs-data/Spain/Madrid/weather_records/records.json
Sauvegardé : /hdfs-data/France/Paris/weather_records/records.json
 """