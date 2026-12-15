# Exercice 2 : affiche les messages d'un topic
# python ex02_consumer.py weather_stream [--from-beginning]

import argparse

from common import create_consumer

parser = argparse.ArgumentParser()
parser.add_argument("topic", help="nom du topic Kafka à lire")
parser.add_argument("--from-beginning", action="store_true", help="relire aussi les anciens messages")
args = parser.parse_args()

consumer = create_consumer(args.topic, from_beginning=args.from_beginning)
print(f"En écoute sur '{args.topic}' (Ctrl+C pour arrêter)...")

try:
    for message in consumer:
        print(f"[partition {message.partition} | offset {message.offset}] {message.value}")
except KeyboardInterrupt:
    print("Arrêt du consommateur")
finally:
    consumer.close()

""" résultats :
    
(base) jovyan@pyspark-notebook:~/work$ python ex02_consumer.py weather_stream --from-beginning
En écoute sur 'weather_stream' (Ctrl+C pour arrêter)...
[partition 0 | offset 0] {'msg': 'Hello Kafka'}
[partition 0 | offset 1] {'latitude': 48.8566, 'longitude': 2.3522, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
[partition 0 | offset 2] {'latitude': 48.8566, 'longitude': 2.3522, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
[partition 0 | offset 3] {'latitude': 48.8566, 'longitude': 2.3522, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
[partition 0 | offset 4] {'latitude': 48.8566, 'longitude': 2.3522, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
[partition 0 | offset 5] {'city': 'Madrid', 'country': 'Spain', 'latitude': 40.4165, 'longitude': -3.70256, 'time': '2026-12-15T10:45', 'temperature': 5.4, 'windspeed': 2.9, 'winddirection': 60, 'weathercode': 0}
[partition 1 | offset 0] {'latitude': 48.8566, 'longitude': 2.3522, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
[partition 1 | offset 1] {'latitude': 48.8566, 'longitude': 2.3522, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
[partition 1 | offset 2] {'msg': 'Hello Kafka'}
[partition 2 | offset 0] {'msg': 'Hello Kafka'}
[partition 2 | offset 1] {'msg': 'Hello Kafka'}
[partition 2 | offset 2] {'latitude': 48.8566, 'longitude': 2.3522, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
[partition 2 | offset 3] {'latitude': 48.8566, 'longitude': 2.3522, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3}
[partition 2 | offset 4] {'city': 'Paris', 'country': 'France', 'latitude': 48.85341, 'longitude': 2.3488, 'time': '2026-12-15T10:45', 'temperature': 11.6, 'windspeed': 9.8, 'winddirection': 216, 'weathercode': 3} """