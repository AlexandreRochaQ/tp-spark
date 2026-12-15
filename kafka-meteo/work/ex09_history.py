"""Exercice 9 : récupération de 10 ans de données météo horaires (API archive Open-Meteo).

Les données brutes sont :
  - envoyées dans le topic Kafka weather_history_raw (un message par heure)
  - sauvegardées dans HDFS : /hdfs-data/{country}/{city}/weather_history_raw/history.json

Usage : python ex09_history.py <ville> <pays> [--years 10]
Exemple : python ex09_history.py Paris France
"""
import argparse
from datetime import date, timedelta

import requests

from common import ARCHIVE_URL, city_dir, create_producer, geocode, write_json_lines

TOPIC = "weather_history_raw"
HOURLY_VARIABLES = ["temperature_2m", "wind_speed_10m", "wind_gusts_10m", "precipitation", "weather_code"]


def download_history(location, years):
    """Télécharge les données horaires des `years` dernières années. Retourne une liste de dict."""
    end = date.today() - timedelta(days=7)  # l'archive a quelques jours de retard
    start = end - timedelta(days=365 * years)
    params = {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(HOURLY_VARIABLES),
        "wind_speed_unit": "ms",  # directement en m/s, comme les seuils d'alerte
        "timezone": "GMT",
    }
    print(f"Téléchargement {start} -> {end} pour {location['city']} ...")
    response = requests.get(ARCHIVE_URL, params=params, timeout=300)
    response.raise_for_status()
    hourly = response.json()["hourly"]  # {"time": [...], "temperature_2m": [...], ...}

    # On passe de colonnes (listes) à des lignes (un dict par heure)
    rows = []
    for i, time in enumerate(hourly["time"]):
        row = {"city": location["city"], "country": location["country"], "time": time}
        for variable in HOURLY_VARIABLES:
            row[variable] = hourly[variable][i]
        rows.append(row)
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("city")
    parser.add_argument("country")
    parser.add_argument("--years", type=int, default=10)
    args = parser.parse_args()

    location = geocode(args.city, args.country)
    rows = download_history(location, args.years)
    print(f"{len(rows)} mesures horaires reçues")

    # 1. Kafka
    producer = create_producer()
    for row in rows:
        producer.send(TOPIC, key=location["city"], value=row)
    producer.flush()
    producer.close()
    print(f"Envoyé dans le topic '{TOPIC}'")

    # 2. HDFS
    path = f"{city_dir(location['country'], location['city'])}/weather_history_raw/history.json"
    write_json_lines(path, rows)
    print(f"Sauvegardé dans HDFS : {path}")
