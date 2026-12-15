"""Fonctions Spark partagées : session, niveaux d'alerte, schéma des messages."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

KAFKA_SERVERS = os.environ.get("KAFKA_SERVERS", "kafka:9092")
HDFS_URI = os.environ.get("HDFS_URI", "hdfs://namenode:9000")
CHECKPOINT_DIR = "/home/jovyan/work/checkpoints"  # même chemin dans tous les conteneurs Spark

# Par défaut on utilise le cluster Spark du docker-compose.
# cores.max=1 : chaque job ne prend qu'un cœur, on peut donc lancer 2 jobs en même temps.
# Pour tout faire tourner dans le conteneur notebook : SPARK_MASTER=local[2]
SPARK_MASTER = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")


def get_spark(app_name):
    spark = (
        SparkSession.builder.appName(app_name)
        .master(SPARK_MASTER)
        .config("spark.cores.max", "1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------- Niveaux d'alerte (exercice 4, réutilisés dans 11, 12 et 13) ----------

def wind_alert_level(windspeed_ms):
    """Vent en m/s : < 10 -> level_0, 10-20 -> level_1, > 20 -> level_2"""
    return (
        F.when(windspeed_ms > 20, "level_2")
        .when(windspeed_ms >= 10, "level_1")
        .otherwise("level_0")
    )


def heat_alert_level(temperature):
    """Température en °C : < 25 -> level_0, 25-35 -> level_1, > 35 -> level_2"""
    return (
        F.when(temperature > 35, "level_2")
        .when(temperature >= 25, "level_1")
        .otherwise("level_0")
    )


def is_alert(level_column):
    """True si le niveau est level_1 ou level_2."""
    return level_column.isin("level_1", "level_2")


# ---------- Schémas JSON des topics ----------

# Topic weather_stream (écrit par ex03 / ex06)
WEATHER_STREAM_SCHEMA = StructType([
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("time", StringType()),            # heure de la mesure Open-Meteo (UTC)
    StructField("temperature", DoubleType()),     # °C
    StructField("windspeed", DoubleType()),       # km/h (unité par défaut d'Open-Meteo)
    StructField("winddirection", DoubleType()),
    StructField("weathercode", IntegerType()),
])

# Topic weather_transformed (écrit par ex04)
WEATHER_TRANSFORMED_SCHEMA = StructType([
    StructField("event_time", TimestampType()),
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("temperature", DoubleType()),     # °C
    StructField("windspeed", DoubleType()),       # m/s
    StructField("weathercode", IntegerType()),
    StructField("wind_alert_level", StringType()),
    StructField("heat_alert_level", StringType()),
])


def read_kafka_json(spark, topic, schema, starting_offsets="latest"):
    """Lit un topic Kafka en streaming et transforme la valeur JSON en colonnes.

    On garde aussi la colonne 'timestamp' du message Kafka (heure de réception)."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    return raw.select(
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(F.col("value").cast("string"), schema).alias("data"),
    ).select("kafka_timestamp", "data.*")


def read_history(spark):
    """Charge les séries historiques horaires de toutes les villes (écrites par ex09)."""
    path = f"{HDFS_URI}/hdfs-data/*/*/weather_history_raw/*.json"
    return spark.read.json(path).withColumn("time", F.to_timestamp("time"))
