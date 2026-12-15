# Exercice 6 : comme l'ex 3 mais à partir d'une ville (géocodage Open-Meteo)
# python ex06_current_weather_city.py Paris France
# python ex06_current_weather_city.py "New York" "United States"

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

""" résultats :
    
(base) jovyan@pyspark-notebook:~/work$ python ex06_current_weather_city.py Madrid Spain --interval 10
Envoi de la météo de {'city': 'Madrid', 'country': 'Spain', 'latitude': 40.4165, 'longitude': -3.70256} dans 'weather_stream' toutes les 10 s (Ctrl+C pour arrêter)
Envoyé : {'city': 'Madrid', 'country': 'Spain', 'latitude': 40.4165, 'longitude': -3.70256, 'time': '2026-12-15T11:00', 'temperature': 6.1, 'windspeed': 2.9, 'winddirection': 60, 'weathercode': 0}
Envoyé : {'city': 'Madrid', 'country': 'Spain', 'latitude': 40.4165, 'longitude': -3.70256, 'time': '2026-12-15T11:00', 'temperature': 6.1, 'windspeed': 2.9, 'winddirection': 60, 'weathercode': 0}
Envoyé : {'city': 'Madrid', 'country': 'Spain', 'latitude': 40.4165, 'longitude': -3.70256, 'time': '2026-12-15T11:00', 'temperature': 6.1, 'windspeed': 2.9, 'winddirection': 60, 'weathercode': 0}
Envoyé : {'city': 'Madrid', 'country': 'Spain', 'latitude': 40.4165, 'longitude': -3.70256, 'time': '2026-12-15T11:00', 'temperature': 6.1, 'windspeed': 2.9, 'winddirection': 60, 'weathercode': 0} """

""" résultats : 
    
(base) jovyan@pyspark-notebook:~/work$ python ex06_current_weather_city.py Paris France --interval 10
Envoi de la météo de {'city': 'Paris', 'country': 'France', 'latitude': 48.85341, 'longitude': 2.3488} dans 'weather_stream' toutes les 10 s (Ctrl+C pour arrêter)
Envoyé : {'city': 'Paris', 'country': 'France', 'latitude': 48.85341, 'longitude': 2.3488, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
Envoyé : {'city': 'Paris', 'country': 'France', 'latitude': 48.85341, 'longitude': 2.3488, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
Envoyé : {'city': 'Paris', 'country': 'France', 'latitude': 48.85341, 'longitude': 2.3488, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3} """

