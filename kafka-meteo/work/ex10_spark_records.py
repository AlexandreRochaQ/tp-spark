"""Exercice 10 : records climatiques locaux (Spark batch sur HDFS).

Pour chaque ville, à partir des 10 ans de données de l'exercice 9 :
  - le jour le plus chaud et le jour le plus froid
  - la rafale de vent la plus forte
  - la période (le mois) la plus pluvieuse

Les records sont :
  - envoyés dans le topic Kafka weather_records
  - sauvegardés dans HDFS : /hdfs-data/{country}/{city}/weather_records/records.json

Usage : spark-submit ex10_spark_records.py
"""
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
