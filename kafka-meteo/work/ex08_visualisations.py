# Exercice 8 : graphiques à partir des alerts.json de HDFS
# (température, vent, alertes par niveau, code météo le plus fréquent par pays)
# Images dans work/output/ex08/
# python ex08_visualisations.py

import os

import matplotlib
matplotlib.use("Agg")  # pas d'écran : on enregistre les images
import matplotlib.pyplot as plt
import pandas as pd

from common import HDFS_ROOT, hdfs_client, read_json_lines

OUTPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "ex08")
os.makedirs(OUTPUT_DIR, exist_ok=True)


def load_alerts():
    """Charge tous les alerts.json de HDFS dans un DataFrame pandas."""
    client = hdfs_client()
    rows = []
    for country in client.list(HDFS_ROOT):
        for city in client.list(f"{HDFS_ROOT}/{country}"):
            path = f"{HDFS_ROOT}/{country}/{city}/alerts.json"
            if client.status(path, strict=False) is not None:
                rows += read_json_lines(path)
    df = pd.DataFrame(rows)
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    return df.sort_values("event_time")


def save(fig, name):
    path = os.path.join(OUTPUT_DIR, name)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)
    print("Graphique enregistré :", path)


def plot_over_time(df, column, ylabel, filename):
    fig, ax = plt.subplots(figsize=(10, 5))
    for city, city_df in df.groupby("city"):
        ax.plot(city_df["event_time"], city_df[column], marker=".", label=city)
    ax.set_xlabel("Heure (UTC)")
    ax.set_ylabel(ylabel)
    ax.legend()
    ax.grid(alpha=0.3)
    save(fig, filename)


def plot_alerts_by_level(df):
    counts = pd.DataFrame({
        "vent": df["wind_alert_level"].value_counts(),
        "chaleur": df["heat_alert_level"].value_counts(),
    }).reindex(["level_0", "level_1", "level_2"]).fillna(0)

    fig, ax = plt.subplots(figsize=(7, 5))
    counts.plot.bar(ax=ax, rot=0)
    ax.set_title("Nombre d'alertes par niveau")
    ax.set_ylabel("Nombre de messages")
    save(fig, "3_alertes_par_niveau.png")
    print(counts, "\n")


def plot_most_frequent_weathercode(df):
    # Nombre d'occurrences de chaque code par pays, puis on garde le plus grand par pays
    counts = df.groupby(["country", "weathercode"]).size().reset_index(name="occurrences")
    top = counts.sort_values("occurrences").groupby("country").tail(1).sort_values("country")

    fig, ax = plt.subplots(figsize=(8, 5))
    bars = ax.bar(top["country"], top["occurrences"])
    for bar, code in zip(bars, top["weathercode"]):
        ax.annotate(f"code {code}", (bar.get_x() + bar.get_width() / 2, bar.get_height()), ha="center", va="bottom")
    ax.set_title("Code météo le plus fréquent par pays")
    ax.set_ylabel("Nombre d'occurrences")
    save(fig, "4_code_meteo_par_pays.png")
    print("Code météo le plus fréquent par pays :\n", top.to_string(index=False), "\n")


if __name__ == "__main__":
    data = load_alerts()
    print(f"{len(data)} messages chargés depuis HDFS\n")

    plot_over_time(data, "temperature", "Température (°C)", "1_temperature.png")
    plot_over_time(data, "windspeed", "Vent (m/s)", "2_vent.png")
    plot_alerts_by_level(data)
    plot_most_frequent_weathercode(data)

""" résultats : 
    
    (base) jovyan@pyspark-notebook:~/work$ python ex08_visualisations.py
175 messages chargés depuis HDFS

Graphique enregistré : /home/jovyan/work/output/ex08/1_temperature.png
Graphique enregistré : /home/jovyan/work/output/ex08/2_vent.png
Graphique enregistré : /home/jovyan/work/output/ex08/3_alertes_par_niveau.png
          vent  chaleur
level_0  175.0    175.0
level_1    0.0      0.0
level_2    0.0      0.0

Graphique enregistré : /home/jovyan/work/output/ex08/4_code_meteo_par_pays.png
Code météo le plus fréquent par pays :
 country  weathercode  occurrences
 France            3           61
  Spain            0           69
Unknown            3           45

 """