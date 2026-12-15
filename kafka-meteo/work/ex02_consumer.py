"""Exercice 2 : consommateur Kafka qui affiche en temps réel les messages d'un topic.

Usage : python ex02_consumer.py <topic> [--from-beginning]
Exemple : python ex02_consumer.py weather_stream
"""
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
