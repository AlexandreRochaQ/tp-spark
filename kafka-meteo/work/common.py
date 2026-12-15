"""Fonctions et paramètres partagés par les scripts du TP (Kafka, HDFS, Open-Meteo)."""
import json
import os

import requests
from hdfs import InsecureClient
from kafka import KafkaConsumer, KafkaProducer

# Depuis les conteneurs : kafka:9092. Depuis le PC : KAFKA_SERVERS=localhost:9094
KAFKA_SERVERS = os.environ.get("KAFKA_SERVERS", "kafka:9092")
HDFS_WEB_URL = os.environ.get("HDFS_WEB_URL", "http://namenode:9870")  # WebHDFS
HDFS_ROOT = "/hdfs-data"

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"


# ---------- Kafka ----------

def create_producer():
    """Producteur Kafka qui envoie des dictionnaires Python en JSON."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key else None,
    )


def create_consumer(topic, group_id=None, from_beginning=False):
    """Consommateur Kafka qui renvoie les messages déjà décodés (dict si JSON)."""
    return KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_SERVERS,
        group_id=group_id,
        auto_offset_reset="earliest" if from_beginning else "latest",
        value_deserializer=decode_message,
    )


def decode_message(raw_bytes):
    text = raw_bytes.decode("utf-8")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text  # message non JSON : on le garde tel quel


# ---------- Open-Meteo ----------

def geocode(city, country):
    """Retourne {city, country, latitude, longitude} pour une ville et un pays."""
    response = requests.get(GEOCODING_URL, params={"name": city, "count": 10}, timeout=30)
    response.raise_for_status()
    results = response.json().get("results", [])

    # On garde le premier résultat dont le pays (nom ou code) correspond
    for place in results:
        if country.lower() in (place.get("country", "").lower(), place.get("country_code", "").lower()):
            return {
                "city": place["name"],
                "country": place["country"],
                "latitude": place["latitude"],
                "longitude": place["longitude"],
            }
    raise ValueError(f"Ville introuvable : {city} ({country})")


# ---------- HDFS ----------

def hdfs_client():
    return InsecureClient(HDFS_WEB_URL, user="root")


def city_dir(country, city):
    """Dossier HDFS d'une ville : /hdfs-data/{country}/{city}"""
    return f"{HDFS_ROOT}/{country}/{city}"


def write_json_lines(path, rows, append=False):
    """Écrit une liste de dict dans HDFS, au format JSON Lines (un objet JSON par ligne)."""
    client = hdfs_client()
    text = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows)

    if append and client.status(path, strict=False) is not None:
        client.write(path, data=text, encoding="utf-8", append=True)
    else:
        # replication=1 : un seul datanode dans le cluster (sinon l'ajout en fin de fichier échoue)
        client.write(path, data=text, encoding="utf-8", overwrite=True, replication=1)


def read_json_lines(path):
    """Lit un fichier JSON Lines de HDFS et retourne une liste de dict."""
    with hdfs_client().read(path, encoding="utf-8") as reader:
        return [json.loads(line) for line in reader.read().splitlines() if line.strip()]
