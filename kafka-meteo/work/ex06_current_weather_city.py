"""Exercice 6 : extension du producteur avec la ville et le pays.

La ville est convertie en latitude/longitude avec l'API de géocodage d'Open-Meteo.
Chaque message contient 'city' et 'country' (partitionnement HDFS et agrégats par région).

Usage : python ex06_current_weather_city.py <ville> <pays> [--interval 60]
Exemples :
    python ex06_current_weather_city.py Paris France
    python ex06_current_weather_city.py Madrid Spain
    python ex06_current_weather_city.py "New York" "United States"
"""
import argparse

from common import geocode
from ex03_current_weather import run

parser = argparse.ArgumentParser()
parser.add_argument("city")
parser.add_argument("country", help="nom du pays en anglais (France, Spain...) ou code (FR, ES...)")
parser.add_argument("--interval", type=int, default=60, help="secondes entre deux envois")
args = parser.parse_args()

location = geocode(args.city, args.country)  # {city, country, latitude, longitude}
run(location, args.interval)
