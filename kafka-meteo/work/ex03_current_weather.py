"""Exercice 3 : producteur current_weather.

Interroge l'API Open-Meteo pour une latitude/longitude et envoie la météo
courante dans le topic weather_stream, toutes les N secondes.

Usage : python ex03_current_weather.py <latitude> <longitude> [--interval 60]
Exemple : python ex03_current_weather.py 48.8566 2.3522
"""
import argparse
import time

import requests

from common import FORECAST_URL, create_producer

TOPIC = "weather_stream"


def get_current_weather(latitude, longitude):
    """Appelle Open-Meteo et retourne la météo courante (dict)."""
    params = {"latitude": latitude, "longitude": longitude, "current_weather": "true"}
    response = requests.get(FORECAST_URL, params=params, timeout=30)
    response.raise_for_status()
    current = response.json()["current_weather"]
    # current = {"time", "temperature" (°C), "windspeed" (km/h), "winddirection", "weathercode", ...}
    return {
        "latitude": latitude,
        "longitude": longitude,
        "time": current["time"],
        "temperature": current["temperature"],
        "windspeed": current["windspeed"],
        "winddirection": current["winddirection"],
        "weathercode": current["weathercode"],
    }


def run(location, interval):
    """Boucle de production. location = dict avec latitude, longitude (+ city, country)."""
    producer = create_producer()
    print(f"Envoi de la météo de {location} dans '{TOPIC}' toutes les {interval} s (Ctrl+C pour arrêter)")
    try:
        while True:
            message = {**location, **get_current_weather(location["latitude"], location["longitude"])}
            # La clé (ville) envoie toujours une même ville dans la même partition
            producer.send(TOPIC, key=location.get("city"), value=message)
            producer.flush()
            print("Envoyé :", message)
            time.sleep(interval)
    except KeyboardInterrupt:
        print("Arrêt du producteur")
    finally:
        producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("latitude", type=float)
    parser.add_argument("longitude", type=float)
    parser.add_argument("--interval", type=int, default=60, help="secondes entre deux envois")
    args = parser.parse_args()

    run({"latitude": args.latitude, "longitude": args.longitude}, args.interval)
