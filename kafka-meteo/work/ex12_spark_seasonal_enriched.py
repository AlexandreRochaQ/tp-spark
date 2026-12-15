# Exercice 12 : vérifie les profils (12 mois, pas de null, valeurs réalistes)
# et ajoute std, min, max, médiane, Q25, Q75 pour la temp et le vent
# -> HDFS .../seasonal_profile_enriched/{year}/profile.json (une version par année)
# spark-submit ex12_spark_seasonal_enriched.py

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

# 1. Profil enrichi par ville et par mois
profile = history.groupBy("country", "city", "month").agg(
    *stats("temperature_2m", "temp"),
    *stats("wind_speed_10m", "wind"),
    F.round(F.avg("any_alert"), 4).alias("alert_probability"),
    F.count("*").alias("nb_hours"),
)

# 2. Validation de chaque ligne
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

# 3. Validation par ville : les 12 mois sont-ils présents ?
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

# Rapport
print("Nombre de mois par ville :")
months_per_city.show(truncate=False)
print("Lignes invalides (valeur manquante ou irréaliste) :")
profile.filter(~F.col("is_valid")).select("country", "city", "month", "has_missing_value", "is_realistic").show()
profile.select("country", "city", "month", "temp_mean", "temp_std", "temp_q25", "temp_median", "temp_q75",
               "wind_mean", "wind_std", "alert_probability", "is_valid", "is_complete").show(50)

# 4. Sauvegarde dans HDFS (un fichier par ville)
rows = [json.loads(line) for line in profile.toJSON().collect()]
cities = {(row["country"], row["city"]) for row in rows}
for country, city in cities:
    city_rows = [row for row in rows if (row["country"], row["city"]) == (country, city)]
    path = f"{city_dir(country, city)}/seasonal_profile_enriched/{YEAR}/profile.json"
    write_json_lines(path, city_rows)
    print("Sauvegardé :", path)

spark.stop()

""" résultats : 
    
    Nombre de mois par ville :
+-------+------+---------+---------------------------------------+
|country|city  |nb_months|months_found                           |
+-------+------+---------+---------------------------------------+
|Spain  |Madrid|12       |[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]|
|France |Paris |12       |[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]|
+-------+------+---------+---------------------------------------+

Lignes invalides (valeur manquante ou irréaliste) :
+-------+----+-----+-----------------+------------+
|country|city|month|has_missing_value|is_realistic|
+-------+----+-----+-----------------+------------+
+-------+----+-----+-----------------+------------+

+-------+------+-----+---------+--------+--------+-----------+--------+---------+--------+-----------------+--------+-----------+
|country|  city|month|temp_mean|temp_std|temp_q25|temp_median|temp_q75|wind_mean|wind_std|alert_probability|is_valid|is_complete|
+-------+------+-----+---------+--------+--------+-----------+--------+---------+--------+-----------------+--------+-----------+
| France| Paris|    1|     4.55|    4.28|     1.4|        4.5|     8.0|     3.87|    2.14|           0.0083|    true|       true|
| France| Paris|    2|     6.33|    4.44|     3.4|        6.9|     9.6|     4.08|    2.08|            0.013|    true|       true|
| France| Paris|    3|     8.41|    4.04|     5.7|        8.3|    11.0|      3.8|    2.04|           0.0054|    true|       true|
| France| Paris|    4|    11.31|    4.98|     8.0|       11.0|    14.4|      3.3|    1.64|           0.0061|    true|       true|
| France| Paris|    5|    14.92|    5.01|    11.3|       14.4|    18.0|      3.2|    1.55|           0.0379|    true|       true|
| France| Paris|    6|    19.49|    5.33|    15.7|       18.7|    22.6|     2.99|    1.46|           0.1568|    true|       true|
| France| Paris|    7|    20.99|    4.83|    17.4|       20.4|    23.9|     3.09|    1.48|           0.1927|    true|       true|
| France| Paris|    8|    20.59|    4.79|    17.2|       19.9|    23.5|     2.91|    1.49|           0.1788|    true|       true|
| France| Paris|    9|    17.16|    4.71|    13.9|       16.9|    20.1|     3.08|    1.67|           0.0617|    true|       true|
| France| Paris|   10|    13.32|    3.85|    10.9|       13.3|    15.7|     3.58|    1.82|           0.0062|    true|       true|
| France| Paris|   11|      8.1|     3.7|     5.5|        8.2|    10.8|     3.61|     1.9|           0.0031|    true|       true|
| France| Paris|   12|     5.97|    4.11|     3.1|        6.2|     9.0|     3.92|    2.11|           0.0061|    true|       true|
|  Spain|Madrid|    1|     5.28|    4.38|     2.2|        5.3|     8.6|     2.75|     1.8|           0.0011|    true|       true|
|  Spain|Madrid|    2|     8.11|     4.5|     5.0|        7.9|    11.1|     2.79|    1.77|           0.0024|    true|       true|
|  Spain|Madrid|    3|    10.28|    4.85|     6.8|        9.6|    13.0|     3.35|    1.98|           0.0075|    true|       true|
|  Spain|Madrid|    4|    13.83|    5.52|     9.9|       13.2|    17.3|     2.92|    1.68|           0.0363|    true|       true|
|  Spain|Madrid|    5|    18.34|     6.0|    13.7|       17.6|    22.5|     2.99|    1.59|           0.1598|    true|       true|
|  Spain|Madrid|    6|    23.99|    6.28|    19.2|       23.5|    28.6|     2.94|    1.53|            0.426|    true|       true|
|  Spain|Madrid|    7|    27.77|    5.62|    23.3|       27.7|    32.3|     3.05|    1.47|           0.6551|    true|       true|
|  Spain|Madrid|    8|    27.25|    5.68|    22.9|       27.1|    31.7|     2.77|    1.45|           0.6223|    true|       true|
|  Spain|Madrid|    9|    21.34|    5.35|    17.4|       20.8|    25.2|     2.59|     1.5|           0.2611|    true|       true|
|  Spain|Madrid|   10|    16.21|    5.11|    12.6|       15.7|    19.5|      2.6|    1.64|           0.0644|    true|       true|
|  Spain|Madrid|   11|     9.81|     3.9|     7.1|        9.9|    12.6|     2.81|    1.78|            0.001|    true|       true|
|  Spain|Madrid|   12|     6.68|    3.62|     4.2|        6.9|     9.3|      2.5|    1.75|           0.0032|    true|       true|
+-------+------+-----+---------+--------+--------+-----------+--------+---------+--------+-----------------+--------+-----------+

Sauvegardé : /hdfs-data/France/Paris/seasonal_profile_enriched/2026/profile.json
Sauvegardé : /hdfs-data/Spain/Madrid/seasonal_profile_enriched/2026/profile.json """