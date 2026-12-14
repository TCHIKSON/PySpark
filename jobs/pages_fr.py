"""Vues quotidiennes des articles de Wikipédia en français (API RDD)."""

import re
import sys
from operator import add

from pyspark import SparkContext, StorageLevel


def lire_articles(lignes):
    """Produit un couple (titre, vues) pour chaque ligne retenue."""
    for ligne in lignes:
        if ligne.startswith(("fr ", "fr.m ")):
            _, titre, vues, _ = ligne.split(" ", 3)
            if titre != "-" and ":" not in titre:
                yield titre, int(vues)


def nombre_de_mots(titre):
    return sum(1 for mot in titre.split("_") if mot)


def main(jour):
    # Énumérer les heures permet à Spark de signaler toute archive manquante.
    chemins = [
        f"/work/data/pageviews/{jour}/pageviews-{jour}-{heure:02d}0000.gz"
        for heure in range(24)
    ]
    with SparkContext(appName=f"Wikipedia FR - {jour}") as sc:
        sc.setLogLevel("WARN")
        vues_par_article = (
            sc.textFile(",".join(chemins))
            .mapPartitions(lire_articles)
            .reduceByKey(add)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        # Après l'agrégation, chaque titre exact apparaît une seule fois.
        pages_distinctes = vues_par_article.count()
        total_vues = vues_par_article.values().sum()
        top_10 = vues_par_article.takeOrdered(
            10, key=lambda article: (-article[1], article[0])
        )
        vues_par_longueur = (
            vues_par_article.map(lambda article: (nombre_de_mots(article[0]), article[1]))
            .reduceByKey(add)
            .collect()
        )

        print(f"Q1 — Pages distinctes le {jour} : {pages_distinctes}")
        print(f"Q2 — Total des vues : {total_vues}")
        print("Q3 — Les 10 articles les plus vus (rang, titre, vues)")
        for rang, (titre, vues) in enumerate(top_10, start=1):
            print(f"{rang}\t{titre}\t{vues}")
        print("Q4 — Vues par nombre de mots du titre (mots, vues)")
        for mots, vues in sorted(vues_par_longueur):
            print(f"{mots}\t{vues}")


if __name__ == "__main__":
    if len(sys.argv) != 2 or not re.fullmatch(r"[0-9]{8}", sys.argv[1]):
        sys.exit(
            "Usage : spark-submit --master spark://spark-master:7077 "
            "/work/jobs/pages_fr.py AAAAMMJJ"
        )
    main(sys.argv[1])
