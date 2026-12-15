# Exercice 11 : profil par ville et par mois (temp et vent moyens, probabilité d'alerte)
# -> HDFS .../seasonal_profile/profile.json
# spark-submit ex11_spark_seasonal_profile.py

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

""" résultats : 
    
    +-------+------+-----+---------+---------+----------------------+----------------------+-----------------+
|country|city  |month|temp_mean|wind_mean|wind_alert_probability|heat_alert_probability|alert_probability|
+-------+------+-----+---------+---------+----------------------+----------------------+-----------------+
|France |Paris |1    |4.55     |3.87     |0.0083                |0.0                   |0.0083           |
|France |Paris |2    |6.33     |4.08     |0.013                 |0.0                   |0.013            |
|France |Paris |3    |8.41     |3.8      |0.0054                |0.0                   |0.0054           |
|France |Paris |4    |11.31    |3.3      |0.0018                |0.0043                |0.0061           |
|France |Paris |5    |14.92    |3.2      |1.0E-4                |0.0378                |0.0379           |
|France |Paris |6    |19.49    |2.99     |0.0013                |0.1556                |0.1568           |
|France |Paris |7    |20.99    |3.09     |0.0                   |0.1927                |0.1927           |
|France |Paris |8    |20.59    |2.91     |0.0011                |0.1778                |0.1788           |
|France |Paris |9    |17.16    |3.08     |8.0E-4                |0.0608                |0.0617           |
|France |Paris |10   |13.32    |3.58     |0.0026                |0.0036                |0.0062           |
|France |Paris |11   |8.1      |3.61     |0.0031                |0.0                   |0.0031           |
|France |Paris |12   |5.97     |3.92     |0.0061                |0.0                   |0.0061           |
|Spain  |Madrid|1    |5.28     |2.75     |0.0011                |0.0                   |0.0011           |
|Spain  |Madrid|2    |8.11     |2.79     |0.0024                |0.0                   |0.0024           |
|Spain  |Madrid|3    |10.28    |3.35     |0.0047                |0.0028                |0.0075           |
|Spain  |Madrid|4    |13.83    |2.92     |1.0E-4                |0.0361                |0.0363           |
|Spain  |Madrid|5    |18.34    |2.99     |5.0E-4                |0.1593                |0.1598           |
|Spain  |Madrid|6    |23.99    |2.94     |3.0E-4                |0.4258                |0.426            |
|Spain  |Madrid|7    |27.77    |3.05     |0.0                   |0.6551                |0.6551           |
|Spain  |Madrid|8    |27.25    |2.77     |0.0                   |0.6223                |0.6223           |
|Spain  |Madrid|9    |21.34    |2.59     |4.0E-4                |0.2607                |0.2611           |
|Spain  |Madrid|10   |16.21    |2.6      |0.0012                |0.0632                |0.0644           |
|Spain  |Madrid|11   |9.81     |2.81     |0.001                 |0.0                   |0.001            |
|Spain  |Madrid|12   |6.68     |2.5      |0.0032                |0.0                   |0.0032           |
+-------+------+-----+---------+---------+----------------------+----------------------+-----------------+

Sauvegardé : /hdfs-data/France/Paris/seasonal_profile/profile.json
Sauvegardé : /hdfs-data/Spain/Madrid/seasonal_profile/profile.json """