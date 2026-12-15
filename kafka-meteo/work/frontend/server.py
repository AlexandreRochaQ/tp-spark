"""Exercice 13 (bis) : frontend global de visualisation météo.

Petit serveur web (bibliothèque standard Python) qui :
  - sert la page index.html (graphiques avec Chart.js)
  - expose une API JSON qui lit les données des exercices précédents dans HDFS

Usage (depuis le dossier work) : python frontend/server.py
Puis ouvrir http://localhost:8050
"""
import json
import os
import sys
from collections import Counter
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # pour importer common
from common import HDFS_ROOT, city_dir, hdfs_client, read_json_lines  # noqa: E402

PORT = 8050
STATIC_DIR = os.path.dirname(os.path.abspath(__file__))
MAX_REALTIME_POINTS = 500


def read_if_exists(path):
    """Lit un fichier JSON Lines de HDFS, ou [] s'il n'existe pas."""
    if hdfs_client().status(path, strict=False) is None:
        return []
    return read_json_lines(path)


def files_under(path, filename):
    """Tous les fichiers `filename` sous un dossier HDFS (recherche récursive)."""
    client = hdfs_client()
    if client.status(path, strict=False) is None:
        return []
    return [f"{folder}/{filename}" for folder, _, files in client.walk(path) if filename in files]


def list_cities():
    client = hdfs_client()
    if client.status(HDFS_ROOT, strict=False) is None:
        return []
    return [
        {"country": country, "city": city}
        for country in client.list(HDFS_ROOT)
        for city in client.list(f"{HDFS_ROOT}/{country}")
    ]


def city_data(country, city):
    """Toutes les données d'une ville : temps réel, records, profil saisonnier, anomalies."""
    base = city_dir(country, city)

    # Profil enrichi le plus récent (exercice 12), sinon profil simple (exercice 11)
    enriched = sorted(files_under(f"{base}/seasonal_profile_enriched", "profile.json"))
    seasonal = read_if_exists(enriched[-1]) if enriched else read_if_exists(f"{base}/seasonal_profile/profile.json")

    anomalies = []
    for path in files_under(f"{base}/anomalies", "anomalies.json"):
        anomalies += read_json_lines(path)

    return {
        "realtime": read_if_exists(f"{base}/alerts.json")[-MAX_REALTIME_POINTS:],
        "records": read_if_exists(f"{base}/weather_records/records.json"),
        "seasonal": sorted(seasonal, key=lambda row: row["month"]),
        "anomalies": sorted(anomalies, key=lambda row: row["event_time"], reverse=True),
    }


def weathercode_by_country():
    """Code météo le plus fréquent par pays (sur toutes les mesures temps réel)."""
    counters = {}
    for place in list_cities():
        for row in read_if_exists(f"{city_dir(place['country'], place['city'])}/alerts.json"):
            counters.setdefault(place["country"], Counter())[row["weathercode"]] += 1
    return [
        {"country": country, "weathercode": counter.most_common(1)[0][0], "count": counter.most_common(1)[0][1]}
        for country, counter in counters.items()
    ]


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=STATIC_DIR, **kwargs)

    def do_GET(self):
        url = urlparse(self.path)
        params = {key: values[0] for key, values in parse_qs(url.query).items()}
        try:
            if url.path == "/api/cities":
                return self.send_json(list_cities())
            if url.path == "/api/city":
                return self.send_json(city_data(params["country"], params["city"]))
            if url.path == "/api/weathercodes":
                return self.send_json(weathercode_by_country())
        except Exception as error:  # on renvoie l'erreur à la page plutôt que de planter
            return self.send_json({"error": str(error)}, status=500)
        return super().do_GET()  # fichiers statiques (index.html)

    def send_json(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    print(f"Frontend sur http://localhost:{PORT} (Ctrl+C pour arrêter)")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
