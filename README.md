# PySpark — Pages vues de Wikipédia en français

Le job [`jobs/pages_fr.py`](jobs/pages_fr.py) utilise l’API RDD de PySpark pour analyser une journée de fréquentation de Wikipédia en français. Il additionne les vues sur ordinateur (`fr`) et sur mobile (`fr.m`) pour chaque titre exact, sur les 24 heures. Il exclut la page `-` et les titres contenant `:`.

## Exécuter le TP

Utiliser Docker avec Compose et le fichier `docker-compose.1w.yml` fourni avec le TP. Placer ce fichier à la racine du dépôt, à côté des dossiers `jobs/` et `data/`. Le cluster monte ces dossiers dans `/work/jobs` et `/work/data`.

### 1. Préparer les données

Pour le 1er novembre 2026, le job attend 24 archives gzip dans `data/pageviews/20261101/`, de `pageviews-20261101-000000.gz` à `pageviews-20261101-230000.gz`. Spark lit directement les fichiers compressés. [Archives horaires de Wikimedia](https://dumps.wikimedia.org/other/pageviews/2026/2026-11/)

Si les archives manquent, placer le script `telecharger.py` fourni avec le TP à la racine du dépôt, puis lancer la commande suivante.

```shell
python telecharger.py
```

### 2. Démarrer le cluster et soumettre le job

Depuis la racine du dépôt, démarrer le cluster à un worker, puis soumettre le job au master. Le dernier argument indique le jour au format `AAAAMMJJ`.

```shell
docker compose -f docker-compose.1w.yml up -d
docker exec crunch-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
```

Les quatre réponses s’affichent dans le terminal. Pour suivre l’exécution, consulter le [master Spark](http://localhost:8080), l’[interface de l’application en cours](http://localhost:4040) ou l’[historique des applications terminées](http://localhost:18080).

### 3. Arrêter le cluster

```shell
docker compose -f docker-compose.1w.yml down
```

## Résultats du 1er novembre 2026

Sur les 24 archives, **1 208 051 pages distinctes** (Q1) ont cumulé **17 403 080 vues** (Q2).

### Q3 — Les 10 articles les plus vus

| Rang | Titre | Vues |
| ---: | --- | ---: |
| 1 | `Florence_Arthaud` | 371 289 |
| 2 | `Olivier_de_Kersauson` | 57 441 |
| 3 | `Vianney` | 40 305 |
| 4 | `Flo_(film)` | 37 461 |
| 5 | `Gabby_Williams` | 33 661 |
| 6 | `Route_du_Rhum` | 33 596 |
| 7 | `Laurent_Bourgnon` | 32 463 |
| 8 | `Rebecca_(film,_1940)` | 31 640 |
| 9 | `Christine_Lagarde` | 25 547 |
| 10 | `Stéphane_Caillard` | 24 647 |

Pour comparer le classement, sélectionner le projet `fr.wikipedia.org`, la journée du 1er novembre 2026 et toutes les plateformes. Topviews applique quelques exclusions supplémentaires. [Comparaison sur Topviews](https://pageviews.wmcloud.org/topviews/?project=fr.wikipedia.org&platform=all-access&date=2026-11-01)

### Q4 — Vues par nombre de mots du titre

Chaque segment non vide séparé par un `_` compte pour un mot. Ainsi, les vues de `Tour_Eiffel` alimentent le groupe de deux mots. Ce groupe arrive en tête avec **9 365 849 vues**.

<details>
<summary>Afficher les 33 groupes</summary>

| Mots dans le titre | Vues cumulées |
| ---: | ---: |
| 1 | 2 601 472 |
| 2 | 9 365 849 |
| 3 | 2 649 563 |
| 4 | 1 270 838 |
| 5 | 770 307 |
| 6 | 336 671 |
| 7 | 194 321 |
| 8 | 86 121 |
| 9 | 73 708 |
| 10 | 24 422 |
| 11 | 16 481 |
| 12 | 5 888 |
| 13 | 3 612 |
| 14 | 1 817 |
| 15 | 834 |
| 16 | 450 |
| 17 | 354 |
| 18 | 99 |
| 19 | 63 |
| 20 | 34 |
| 21 | 26 |
| 22 | 20 |
| 23 | 20 |
| 24 | 5 |
| 25 | 4 |
| 26 | 68 |
| 27 | 19 |
| 29 | 6 |
| 30 | 2 |
| 31 | 1 |
| 32 | 2 |
| 33 | 2 |
| 36 | 1 |

</details>
