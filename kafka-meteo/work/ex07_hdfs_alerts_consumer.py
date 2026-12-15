"""Exercice 7 : consommateur Kafka qui sauvegarde weather_transformed dans HDFS.

Chaque message (avec ses niveaux d'alerte vent/chaleur) est ajouté à :
    /hdfs-data/{country}/{city}/alerts.json   (format JSON Lines : un message par ligne)

Tous les messages sont gardés, y compris level_0 : l'exercice 8 a besoin de la série
complète pour tracer la température et le vent. Pour ne garder que les vraies alertes
(level_1 / level_2), lancer avec --only-alerts.

Usage : python ex07_hdfs_alerts_consumer.py [--only-alerts]
"""
import argparse

from common import city_dir, create_consumer, write_json_lines

parser = argparse.ArgumentParser()
parser.add_argument("--only-alerts", action="store_true", help="ignorer les messages sans alerte")
args = parser.parse_args()


def has_alert(message):
    return message["wind_alert_level"] != "level_0" or message["heat_alert_level"] != "level_0"


# group_id : Kafka retient où on s'est arrêté, pas de doublon au redémarrage
consumer = create_consumer("weather_transformed", group_id="hdfs-alerts-writer", from_beginning=True)
print("Écriture de weather_transformed dans HDFS (Ctrl+C pour arrêter)...")

try:
    for message in consumer:
        alert = message.value
        if args.only_alerts and not has_alert(alert):
            continue
        path = f"{city_dir(alert['country'], alert['city'])}/alerts.json"
        write_json_lines(path, [alert], append=True)
        print(f"{path} <- {alert['event_time']} vent={alert['wind_alert_level']} chaleur={alert['heat_alert_level']}")
except KeyboardInterrupt:
    print("Arrêt du consommateur")
finally:
    consumer.close()
