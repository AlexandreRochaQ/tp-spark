# Exercice 7 : sauvegarde weather_transformed dans /hdfs-data/{country}/{city}/alerts.json
# On garde aussi les level_0 car l'ex 8 a besoin de toute la série.
# --only-alerts pour ne garder que level_1 / level_2
# python ex07_hdfs_alerts_consumer.py [--only-alerts]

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

""" résultats :
    
    (base) jovyan@pyspark-notebook:~/work$ python ex07_hdfs_alerts_consumer.py
Écriture de weather_transformed dans HDFS (Ctrl+C pour arrêter)...
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:19:58.942Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:20:09.065Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:19:56.315Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:20:06.432Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:20:16.550Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:20:19.184Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:20:26.711Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:20:29.297Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:20:36.826Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:20:39.424Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:20:46.946Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:20:49.542Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:20:57.074Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:20:59.663Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:21:07.190Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:21:09.777Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:21:17.315Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:21:19.896Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:21:27.484Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:21:30.015Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:21:37.606Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:21:40.135Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:21:47.730Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:21:50.272Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:21:57.842Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:22:00.392Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:22:07.987Z vent=level_0 chaleur=level_0
/hdfs-data/Spain/Madrid/alerts.json <- 2026-12-15T11:22:10.510Z vent=level_0 chaleur=level_0
/hdfs-data/France/Paris/alerts.json <- 2026-12-15T11:22:18.109Z vent=level_0 chaleur=level_0 """