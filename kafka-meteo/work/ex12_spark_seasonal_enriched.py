"""Exercice 12 : validation et enrichissement des profils saisonniers (Spark batch).

Validation :
  - chaque ville possède bien les 12 mois
  - pas de valeur manquante (ex : température moyenne de janvier absente)
  - valeurs réalistes : température entre -50 et +60 °C, vent entre 0 et 60 m/s

Enrichissement, pour la température et le vent de chaque mois :
  - écart-type (std), min, max
  - médiane, quantiles Q25 et Q75

Résultat dans HDFS : /hdfs-data/{country}/{city}/seasonal_profile_enriched/{year}/profile.json
({year} = année de calcul du profil, pour garder un historique des versions)

Usage : spark-submit ex12_spark_seasonal_enriched.py
"""
import json
from datetime import date

from pyspark.sql import functions as F

from common import city_dir, write_json_lines
from spark_common import get_spark, heat_alert_level, is_alert, read_history, wind_alert_level

TEMP_MIN, TEMP_MAX = -50, 60
WIND_MIN, WIND_MAX = 0, 60
YEAR = date.today().year


def stats(column, prefix):
    """Liste des statistiques Spark pour une colonne (moyenne, std, min, max, quantiles)."""
    return [
        F.round(F.avg(column), 2).alias(f"{prefix}_mean"),
        F.round(F.stddev(column), 2).alias(f"{prefix}_std"),
        F.min(column).alias(f"{prefix}_min"),
        F.max(column).alias(f"{prefix}_max"),
        F.percentile_approx(column, 0.25).alias(f"{prefix}_q25"),
        F.percentile_approx(column, 0.5).alias(f"{prefix}_median"),
        F.percentile_approx(column, 0.75).alias(f"{prefix}_q75"),
    ]


spark = get_spark("ex12_seasonal_enriched")

history = (
    read_history(spark)
    .withColumn("month", F.month("time"))
    .withColumn("wind_alert", is_alert(wind_alert_level(F.col("wind_speed_10m"))).cast("int"))
    .withColumn("heat_alert", is_alert(heat_alert_level(F.col("temperature_2m"))).cast("int"))
    .withColumn("any_alert", F.greatest("wind_alert", "heat_alert"))
)

# ---------- 1. Profil enrichi par ville et par mois ----------
profile = history.groupBy("country", "city", "month").agg(
    *stats("temperature_2m", "temp"),
    *stats("wind_speed_10m", "wind"),
    F.round(F.avg("any_alert"), 4).alias("alert_probability"),
    F.count("*").alias("nb_hours"),
)

# ---------- 2. Validation de chaque ligne ----------
value_columns = [c for c in profile.columns if c not in ("country", "city", "month")]
has_missing_value = F.greatest(*[F.col(c).isNull() for c in value_columns])
temp_ok = (F.col("temp_min") >= TEMP_MIN) & (F.col("temp_max") <= TEMP_MAX)
wind_ok = (F.col("wind_min") >= WIND_MIN) & (F.col("wind_max") <= WIND_MAX)

profile = (
    profile
    .withColumn("has_missing_value", has_missing_value)
    .withColumn("is_realistic", temp_ok & wind_ok)
    .withColumn("is_valid", ~F.col("has_missing_value") & F.col("is_realistic"))
)

# ---------- 3. Validation par ville : les 12 mois sont-ils présents ? ----------
months_per_city = profile.groupBy("country", "city").agg(
    F.countDistinct("month").alias("nb_months"),
    F.sort_array(F.collect_set("month")).alias("months_found"),
)
profile = (
    profile.join(months_per_city.select("country", "city", "nb_months"), ["country", "city"])
    .withColumn("is_complete", F.col("nb_months") == 12)
    .withColumn("profile_year", F.lit(YEAR))
    .orderBy("country", "city", "month")
)

# ---------- Rapport ----------
print("Nombre de mois par ville :")
months_per_city.show(truncate=False)
print("Lignes invalides (valeur manquante ou irréaliste) :")
profile.filter(~F.col("is_valid")).select("country", "city", "month", "has_missing_value", "is_realistic").show()
profile.select("country", "city", "month", "temp_mean", "temp_std", "temp_q25", "temp_median", "temp_q75",
               "wind_mean", "wind_std", "alert_probability", "is_valid", "is_complete").show(50)

# ---------- 4. Sauvegarde dans HDFS (un fichier par ville) ----------
rows = [json.loads(line) for line in profile.toJSON().collect()]
cities = {(row["country"], row["city"]) for row in rows}
for country, city in cities:
    city_rows = [row for row in rows if (row["country"], row["city"]) == (country, city)]
    path = f"{city_dir(country, city)}/seasonal_profile_enriched/{YEAR}/profile.json"
    write_json_lines(path, city_rows)
    print("Sauvegardé :", path)

spark.stop()
