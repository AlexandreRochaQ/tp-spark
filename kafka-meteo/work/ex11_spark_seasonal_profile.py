"""Exercice 11 : climatologie urbaine, profil saisonnier par mois (Spark batch).

Pour chaque ville et chaque mois (1 à 12), sur les 10 ans de données horaires :
  - température moyenne
  - vitesse moyenne du vent
  - probabilité d'alerte (part des heures en level_1 ou level_2), vent, chaleur et globale

Résultat dans HDFS : /hdfs-data/{country}/{city}/seasonal_profile/profile.json

Usage : spark-submit ex11_spark_seasonal_profile.py
"""
import json

from pyspark.sql import functions as F

from common import city_dir, write_json_lines
from spark_common import get_spark, heat_alert_level, is_alert, read_history, wind_alert_level

spark = get_spark("ex11_seasonal_profile")

history = (
    read_history(spark)
    .withColumn("month", F.month("time"))
    # mêmes seuils que l'exercice 4 (le vent de l'archive est déjà en m/s)
    .withColumn("wind_alert", is_alert(wind_alert_level(F.col("wind_speed_10m"))).cast("int"))
    .withColumn("heat_alert", is_alert(heat_alert_level(F.col("temperature_2m"))).cast("int"))
    .withColumn("any_alert", F.greatest("wind_alert", "heat_alert"))
)

# La moyenne d'une colonne 0/1 donne une probabilité (proportion d'heures en alerte)
profile = (
    history.groupBy("country", "city", "month")
    .agg(
        F.round(F.avg("temperature_2m"), 2).alias("temp_mean"),
        F.round(F.avg("wind_speed_10m"), 2).alias("wind_mean"),
        F.round(F.avg("wind_alert"), 4).alias("wind_alert_probability"),
        F.round(F.avg("heat_alert"), 4).alias("heat_alert_probability"),
        F.round(F.avg("any_alert"), 4).alias("alert_probability"),
    )
    .orderBy("country", "city", "month")
)
profile.show(50, truncate=False)

# Un fichier par ville
rows = [json.loads(line) for line in profile.toJSON().collect()]
cities = {(row["country"], row["city"]) for row in rows}
for country, city in cities:
    city_rows = [row for row in rows if (row["country"], row["city"]) == (country, city)]
    path = f"{city_dir(country, city)}/seasonal_profile/profile.json"
    write_json_lines(path, city_rows)
    print("Sauvegardé :", path)

spark.stop()
