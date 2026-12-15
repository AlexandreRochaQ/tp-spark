# TP Kafka : météo en temps réel avec Kafka, Spark Streaming et HDFS

Pipeline de données météo construit sur l'API [Open-Meteo](https://open-meteo.com/) :

```
Open-Meteo ──> producteur Python ──> Kafka [weather_stream]
                                          │
                                   Spark Streaming (ex04)
                                          │
                                   Kafka [weather_transformed] ──> agrégats Spark (ex05)
                                          │                    ──> consommateur HDFS (ex07) ──> graphiques (ex08)
                                          │
Archive Open-Meteo (10 ans) ──> Kafka [weather_history_raw] + HDFS (ex09)
                                          │
                       Spark batch : records (ex10), profils saisonniers (ex11, ex12)
                                          │
              Spark Streaming : temps réel vs historique (ex13) ──> Kafka [weather_anomalies] + HDFS
                                          │
                                 Frontend web (http://localhost:8050)
```

## Lancer l'environnement

```bash
docker compose up -d --build      # 1re fois : ~5 min pour construire l'image
docker compose down               # tout arrêter
```

| Service    | Adresse                                   |
|------------|-------------------------------------------|
| JupyterLab | http://localhost:8888                     |
| Spark UI   | http://localhost:4040 (puis 4041, 4042)   |
| Master Spark | http://localhost:8080                   |
| HDFS       | http://localhost:9870                     |
| Frontend   | http://localhost:8050                     |

Tous les scripts se lancent **depuis un terminal JupyterLab** (Fichier > Nouveau > Terminal), dans le dossier `work` :

```bash
cd ~/work
```

- scripts Python simples : `python exXX_....py`
- jobs Spark : `spark-submit exXX_....py`

Les jobs Spark utilisent le cluster (`spark://spark-master:7077`) avec 1 cœur chacun :
on peut donc en faire tourner 2 en même temps. Pour lancer un job dans le conteneur
notebook sans le cluster : `SPARK_MASTER=local[2] spark-submit exXX_....py`.

## Organisation du code

| Fichier | Rôle |
|---------|------|
| `work/common.py` | paramètres et fonctions communes : Kafka, HDFS, géocodage |
| `work/spark_common.py` | fonctions Spark communes : session, niveaux d'alerte, schémas JSON |
| `work/exXX_*.py` | un script par exercice |
| `work/frontend/` | interface web (exercice 13 bis) |

## Exercices

### Exercice 1 : topic et message statique
```bash
python ex01_hello_kafka.py
```
Crée le topic `weather_stream` et envoie `{"msg": "Hello Kafka"}`.

Équivalent en ligne de commande (dans le conteneur Kafka) :
```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic weather_stream
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic weather_stream
```

### Exercice 2 : consommateur
```bash
python ex02_consumer.py weather_stream                    # nouveaux messages seulement
python ex02_consumer.py weather_stream --from-beginning   # avec l'historique
```

### Exercice 3 : producteur météo (latitude / longitude)
```bash
python ex03_current_weather.py 48.8566 2.3522             # un envoi par minute
python ex03_current_weather.py 48.8566 2.3522 --interval 10
```

### Exercice 4 : transformation et alertes (Spark Streaming)
```bash
spark-submit ex04_spark_transform.py
```
Lit `weather_stream` et écrit dans `weather_transformed` :
- `event_time` : heure de réception du message Kafka. Open-Meteo ne met à jour sa mesure
  que toutes les 15 min, son champ `time` ne permettrait pas de fenêtres de 1 à 5 min.
- `windspeed` : converti de km/h (unité d'Open-Meteo) en m/s, l'unité des seuils.
- `wind_alert_level` : < 10 m/s → `level_0`, 10–20 → `level_1`, > 20 → `level_2`
- `heat_alert_level` : < 25 °C → `level_0`, 25–35 → `level_1`, > 35 → `level_2`

Les messages qui ne sont pas des mesures (ex : `Hello Kafka`) sont ignorés.

### Exercice 5 : agrégats sur fenêtre glissante
```bash
spark-submit ex05_spark_aggregates.py
```
Fenêtre de 5 min qui glisse toutes les minutes, par ville et pays : nombre d'alertes vent,
nombre d'alertes chaleur (level_1 ou level_2), total des alertes, température moyenne / min / max.
Résultats affichés dans la console.

### Exercice 6 : producteur par ville et pays
```bash
python ex06_current_weather_city.py Paris France
python ex06_current_weather_city.py Madrid Spain
python ex06_current_weather_city.py "New York" "United States"
```
La ville est convertie en coordonnées avec l'API de géocodage. Chaque message contient
`city` et `country`, et la ville sert de clé Kafka (une ville = une partition).

### Exercice 7 : sauvegarde dans HDFS
```bash
python ex07_hdfs_alerts_consumer.py                 # tous les messages
python ex07_hdfs_alerts_consumer.py --only-alerts   # seulement level_1 / level_2
```
Écrit dans `/hdfs-data/{country}/{city}/alerts.json` (JSON Lines : un message par ligne).
Par défaut tous les messages sont gardés avec leurs niveaux d'alerte, pour que l'exercice 8
puisse tracer l'évolution complète de la température et du vent.

### Exercice 8 : visualisations
```bash
python ex08_visualisations.py
```
Crée 4 graphiques dans `work/output/ex08/` : température, vent, alertes par niveau,
code météo le plus fréquent par pays.

### Exercice 9 : 10 ans d'historique
```bash
python ex09_history.py Paris France
python ex09_history.py Madrid Spain
```
Données horaires (température, vent, rafales, précipitations, code météo) de l'API archive.
Envoyées dans le topic `weather_history_raw` et sauvegardées dans
`/hdfs-data/{country}/{city}/weather_history_raw/history.json`.

Un nom de topic Kafka ne peut pas contenir de `/` : le topic s'appelle donc
`weather_history_raw` et le chemin de l'énoncé est utilisé pour HDFS.
Il en va de même pour `weather_records` dans l'exercice 10.

### Exercice 10 : records climatiques
```bash
spark-submit ex10_spark_records.py
```
Pour chaque ville : jour le plus chaud, jour le plus froid, rafale la plus forte et mois le plus pluvieux.
Envoyés dans le topic `weather_records` et dans `/hdfs-data/{country}/{city}/weather_records/records.json`.

### Exercice 11 : profils saisonniers
```bash
spark-submit ex11_spark_seasonal_profile.py
```
Par ville et par mois : température moyenne, vent moyen, probabilité d'alerte
(part des heures en level_1 ou level_2, avec les mêmes seuils que l'exercice 4).
Résultat dans `/hdfs-data/{country}/{city}/seasonal_profile/profile.json`.

### Exercice 12 : validation et enrichissement
```bash
spark-submit ex12_spark_seasonal_enriched.py
```
- Validation : 12 mois présents (`is_complete`), pas de valeur manquante (`has_missing_value`),
  valeurs réalistes entre -50 et +60 °C et entre 0 et 60 m/s (`is_realistic`).
- Enrichissement : écart-type, min, max, médiane, Q25, Q75 pour la température et le vent.
- Résultat dans `/hdfs-data/{country}/{city}/seasonal_profile_enriched/{year}/profile.json`
  (`{year}` = année de calcul du profil).

### Exercice 13 : anomalies (Batch vs Speed)
```bash
spark-submit ex13_spark_anomalies.py
```
Jointure du flux `weather_transformed` avec les profils de l'exercice 12 sur `{country, city, month}` :

| Règle | anomaly_type |
|-------|--------------|
| écart entre la température et `temp_mean` supérieur à 5 °C | `heat_wave` / `cold_wave` |
| vent > `wind_mean` + 2 × `wind_std` | `wind_storm` |
| alerte level_1/2 alors que la probabilité historique est < 5 % | `unexpected_alert` |

Publication dans le topic `weather_anomalies` et dans
`/hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json`.

### Exercice 13 bis : frontend
```bash
python frontend/server.py
```
Ouvrir http://localhost:8050 : température et vent en temps réel, alertes par niveau,
code météo par pays, records, profil saisonnier et anomalies. La page se met à jour toutes les 30 s.

## Ordre de lancement conseillé

Chaque commande dans un terminal différent :

1. `python ex01_hello_kafka.py`
2. `spark-submit ex04_spark_transform.py`
3. `python ex06_current_weather_city.py Paris France` (et d'autres villes)
4. `python ex07_hdfs_alerts_consumer.py`
5. `spark-submit ex05_spark_aggregates.py`, observer quelques fenêtres puis l'arrêter (Ctrl+C)
6. `python ex09_history.py Paris France` (pour chaque ville)
7. `spark-submit ex10_spark_records.py`, puis `ex11`, puis `ex12`
8. `spark-submit ex13_spark_anomalies.py`
9. `python ex08_visualisations.py` et `python frontend/server.py`

Le cluster n'a que 2 cœurs et chaque job Spark en prend un : ex04 tourne en continu,
donc il ne reste de la place que pour **un seul autre job Spark à la fois**.

Pour repartir de zéro dans un job streaming, supprimer son dossier dans `work/checkpoints/`.
