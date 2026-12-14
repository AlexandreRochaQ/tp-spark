import sys

from pyspark import SparkContext

# Le jour est passé en argument, par exemple 20261101
jour = sys.argv[1]
chemin = f"/work/data/pageviews/{jour}/"

# On se connecte au master du cluster (pas de mode local)
sc = SparkContext(master="spark://spark-master:7077", appName=f"pages_fr_{jour}")
sc.setLogLevel("WARN")


def lire_ligne(ligne):
    """Transforme 'fr.m Tour_Eiffel 231 0' en ('Tour_Eiffel', 231).
    Renvoie None si la ligne doit être ignorée."""
    champs = ligne.split(" ")
    if len(champs) != 4:
        return None
    projet, page, vues, _ = champs
    if projet not in ("fr", "fr.m"):
        return None
    if page == "-" or ":" in page:
        return None
    return (page, int(vues))


lignes = sc.textFile(chemin)
vues = lignes.map(lire_ligne).filter(lambda x: x is not None)

# Vues de chaque article, additionnées sur desktop + mobile et les 24 heures
vues_par_page = vues.reduceByKey(lambda a, b: a + b).cache()

# Q1 : nombre de pages distinctes
q1 = vues_par_page.count()

# Q2 : nombre total de vues
q2 = vues_par_page.values().sum()

# Q3 : les 10 articles les plus vus
q3 = vues_par_page.takeOrdered(10, key=lambda x: -x[1])

# Q4 : vues totales selon le nombre de mots du titre (mots séparés par _)
q4 = (
    vues_par_page
    .map(lambda x: (len(x[0].split("_")), x[1]))
    .reduceByKey(lambda a, b: a + b)
    .sortByKey()
    .collect()
)

# résultats de l'exercice sur ma machine

""" 
Q1 - Pages distinctes : 1208051
Q2 - Vues totales : 17403080
Q3 - Top 10 des articles :
   1. Florence_Arthaud : 371289
   2. Olivier_de_Kersauson : 57441
   3. Vianney : 40305
   4. Flo_(film) : 37461
   5. Gabby_Williams : 33661
   6. Route_du_Rhum : 33596
   7. Laurent_Bourgnon : 32463
   8. Rebecca_(film,_1940) : 31640
   9. Christine_Lagarde : 25547
  10. Stéphane_Caillard : 24647
Q4 - Vues par nombre de mots du titre :
  1 mot(s) : 2601470
  2 mot(s) : 9365850
  3 mot(s) : 2649563
  4 mot(s) : 1270839
  5 mot(s) : 770307
  6 mot(s) : 336671
  7 mot(s) : 194321
  8 mot(s) : 86121
  9 mot(s) : 73708
  10 mot(s) : 24422
  11 mot(s) : 16481
  12 mot(s) : 5888
  13 mot(s) : 3612
  14 mot(s) : 1817
  15 mot(s) : 834
  16 mot(s) : 450
  17 mot(s) : 354
  18 mot(s) : 99
  19 mot(s) : 63
  20 mot(s) : 34
  21 mot(s) : 26
  22 mot(s) : 20
  23 mot(s) : 20
  24 mot(s) : 5
  25 mot(s) : 4
  26 mot(s) : 68
  27 mot(s) : 19
  29 mot(s) : 6
  30 mot(s) : 2
  31 mot(s) : 1
  32 mot(s) : 2
  33 mot(s) : 2
  36 mot(s) : 1 
  """
  
print(f"===== Wikipédia FR, jour {jour} =====")

print(f"Q1 - Pages distinctes : {q1}")

print(f"Q2 - Vues totales : {q2}")

print("Q3 - Top 10 des articles :")
for rang, (page, total) in enumerate(q3, start=1):
    print(f"  {rang:2d}. {page} : {total}")

print("Q4 - Vues par nombre de mots du titre :")
for nb_mots, total in q4:
    print(f"  {nb_mots} mot(s) : {total}")

sc.stop()
