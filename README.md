# ColdChain : pipeline temps réel Kafka + Spark Structured Streaming

Projet du module Real Time Data Engineering (Efrei Bordeaux, M1). Chaîne Bronze / Rejects / Silver / Gold (fenêtres fixes de 20 s et glissantes de 60 s, pas 20 s), avec benchmark, reprise après arrêt, réconciliation et tableau de bord.

Toutes les commandes se lancent depuis le dossier du projet. Toutes les heures sont en **UTC**. Ne jamais utiliser `docker compose down -v` (il supprime le volume Kafka).

## 1. Démarrage

```bash
docker compose up -d --build                      # Kafka (1 broker) + conteneur "lab" (Spark 3.5.3)
docker compose exec lab python init_topics.py     # topics coldchain.sensors et coldchain.doors (3 partitions)
```

Terminal 1 : pipeline (laisser tourner, arrêt par Ctrl+C) :

```bash
docker compose exec lab python pipeline.py --stage all_plus
```

Options : `--trigger 5` (secondes, défaut 5), `--cap 10000` (offsets par lot), `--shuffle 4`. Étapes : `bronze, quality, gold, all, sliding, goldplus, all_plus`. Sorties : `output/{bronze,rejects,silver,gold,gold_sliding}`, état : `checkpoints/`, progression : `metrics/<requête>.jsonl`.

Terminal 2 : producteurs (20 msg/s pendant 120 s) :

```bash
docker compose exec lab sh -c "python producer.py --source sensors --rate 15 --seconds 120 & python producer.py --source doors --rate 5 --seconds 120 & wait"
```

## 2. Scripts de lecture et de preuve (lecture seule)

Ils ne lisent que les fichiers committés (journal `_spark_metadata`) et ne modifient aucune sortie. À lancer dans le conteneur : `docker compose exec lab python ...`.

| Commande | Rôle |
|---|---|
| `analyse_gold.py` | Rapports `reports/latest_gold.json` et `reports/incidents.json` (statut par site, incidents). Rejouée deux fois, elle donne le même résultat (md5 identique). |
| `reconcile.py` | Compare le Gold fixe au recalcul batch depuis Silver ; écrit `reports/reconcile.json`. |
| `lag.py bronze` | Retard du consommateur par partition. `lag.py bronze --attendre` boucle jusqu'à retard 0 et affiche la durée. |
| `metrics_report.py --start 2026-12-11T04:09:26Z --end 2026-12-11T04:11:43Z --silver output/silver` | Mesures par intervalle UTC : lots, lignes, trigger médian, p95 de `event_age_ms`. Option `--export fichier.json`. |
| `bilan_faults.py 2026-12-11T04:09:26Z 2026-12-11T04:24:45Z` | Bilan des messages Kafka sur l'intervalle (Bronze, Rejects, Silver). |
| `audit_h.py 2026-12-11T04:09:26Z 2026-12-11T04:24:45Z` | Audit après reprise : unicité Bronze, Silver, Gold fixe et glissant. Code de sortie 1 en cas d'échec. |
| `dashboard.py` | Tableau de bord `reports/dashboard.html` (voir section 4). |
| `chart_benchmark.py` | Graphique `reports/benchmark_g.png` (voir section 5). |

## 3. Cas de test

Cas déterministe (J3) : `test_gold_b.py` travaille dans `/tmp`, sans toucher à `output/` ni à `checkpoints/` :

```bash
docker compose exec lab python test_gold_b.py
```

Cas déterministe, retard et rejeu avec Silver contrôlé (`fixture_silver.py`, `assert_gold.py`) : à faire dans une **copie isolée** du projet, car `fixture_silver.py` écrit dans `output/silver`. Ne jamais le lancer dans le dossier de travail.

```bash
docker compose stop lab                       # libère le port 4040
cp -r coldchain-streaming coldchain-streaming_j3
cd coldchain-streaming_j3 && rm -rf output checkpoints metrics
docker compose -p coldchain-j3-fixture up -d --build
docker compose -p coldchain-j3-fixture exec lab python fixture_silver.py initial
docker compose -p coldchain-j3-fixture exec lab python pipeline.py --stage goldplus     # laisser tourner, Ctrl+C à la fin
docker compose -p coldchain-j3-fixture exec lab python fixture_silver.py advance
docker compose -p coldchain-j3-fixture exec lab python assert_gold.py                   # attendu : gold OK, gold_sliding OK, frontières OK
```

Les résultats attendus sont vérifiés par les assertions de `assert_gold.py`.

Reprise après arrêt (scénario J4-H) : lancer le pipeline et des producteurs, arrêter Spark par Ctrl+C, relancer la même commande de pipeline, attendre `lag.py bronze --attendre`, puis `audit_h.py` sur l'intervalle de l'essai. Le résultat attendu est zéro doublon et Bronze = Silver = nombre de messages produits.

## 4. Tableau de bord

```bash
docker compose exec lab python dashboard.py
xdg-open reports/dashboard.html
```

Un instantané, rafraîchi en relançant la commande. Vue métier (par site : dernière fenêtre fixe, statut, présence des données, fenêtre glissante, incidents avec durée observée) et vue technique (dernier commit, état des requêtes, réconciliation). Cas d'anomalie avec des données anciennes :

```bash
docker compose exec lab python dashboard.py --gold fixture_gold/gold --sliding fixture_gold_sliding --metrics fixture_metrics --reconcile fixture_reports/reconcile.json --out reports/dashboard_anomalie.html
```

Seuils : requête sans lot récent après 30 s, données anciennes après 120 s, site silencieux à partir de 40 s de retard.

## 5. Benchmark (J4-G) et mesures

Débit total en messages par seconde, pendant 120 s, avec `producer.py` (capteurs et portes en parallèle) ; le scénario 3 utilise `pipeline.py --stage all_plus --trigger 2`.

| | Scénario 1 (20 msg/s, trigger 5) | Scénario 2 (100 msg/s, trigger 5) | Scénario 3 (100 msg/s, trigger 2) |
|---|---|---|---|
| Messages | 2 400 | 12 000 | 12 000 |
| Vidange | ≤ 36 s (non mesurée) | 6,0 s | ≈ 80 s (dont un arrêt d'environ 75 s) |
| p95 `event_age_ms` | 4 928 ms | 4 796 ms | 5 475 ms |
| Trigger médian Silver | 4 726 ms | 3 294 ms | 4 084,5 ms |
| Perte / doublon | 0 / 0 | 0 / 0 | 0 / 0 |

Graphique : `python -m venv /tmp/cbvenv && /tmp/cbvenv/bin/pip install matplotlib && /tmp/cbvenv/bin/python chart_benchmark.py` (sur l'hôte, pas dans `lab`).

Reprise (J4-H, 2026-12-11) : arrêt de Spark à 04:11:43, redémarrage lancé à 04:13:37, premiers lots à 04:17:18, retard nul à 04:17:39. Audit : 7 800 messages = 7 800 uniques = 7 800 dans Silver, zéro doublon. Réconciliation : 201 fenêtres identiques sur 201.

## 6. Contenu du dossier

| Fichier | Rôle |
|---|---|
| `compose.yaml`, `Dockerfile`, `requirements.txt` | Environnement (Kafka 3.9.2 et Spark 3.5.3) |
| `init_topics.py`, `producer.py` | Création des topics, génération des messages |
| `pipeline.py` | Pipeline Spark (toutes les couches) |
| `inspect_data.py` | Inspection des couches Parquet |
| `analyse_gold.py`, `reconcile.py`, `lag.py`, `metrics_report.py`, `bilan_faults.py`, `audit_h.py` | Preuves et rapports (section 2) |
| `dashboard.py`, `chart_benchmark.py` | Restitution (sections 4 et 5) |
| `test_gold_b.py`, `assert_gold.py`, `fixture_silver.py`, `data/fixture_avance.csv` | Cas déterministes J3 (section 3) |
| `test_analyse_gold.py` | Aide au benchmark (état Kafka) et tests de `analyse_gold.py` |
| `data/` | Référentiel des sites (`sites.csv`) et données d'entrée |
| `DOSSIER_ARCHITECTURE.md` | Dossier d'architecture |