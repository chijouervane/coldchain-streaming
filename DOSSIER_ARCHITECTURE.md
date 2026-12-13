# Dossier d'architecture ColdChain

## J4-J.1 Vue d'ensemble

Kafka (`coldchain.sensors`, `coldchain.doors`, 3 partitions chacun) → Spark Structured Streaming 3.5.3 → fichiers Parquet : **Bronze** (brut + métadonnées Kafka), **Rejects** (messages invalides avec `reason`), **Silver** (événements validés, dédupliqués, enrichis), **Gold fixe** (fenêtres de 20 s) et **Gold glissant** (60 s, pas 20 s). Un tableau de bord statique (`dashboard.py`) lit uniquement les fichiers committés.

## J4-J.2 Schéma réel (lu dans les fichiers Parquet produits)

| Couche | Colonnes (type) |
|---|---|
| Bronze | key (string), raw (string), topic (string), partition (int32), offset (int64), kafka_time (timestamp), processed_at (timestamp) |
| Rejects | raw, topic, partition, offset, kafka_time, reason (string) |
| Silver | event_id (string), site_id (string), event_time (timestamp), source (string), temp_c (double), door_open (bool), city (string), max_temp_c (double), alert (bool), event_age_ms (int64), topic, partition, offset |
| Gold fixe | window_start, window_end (timestamp), site_id, city, events (int64), sensor_count (int64), avg_temp_c, max_temp_c (double), door_opens (int64), alerts (int64) |
| Gold glissant | colonnes du Gold fixe + door_count (int64), alert_rate (double), max_excess_c (double) |

Clés d'unicité vérifiées par `audit_h.py` : Bronze `(topic, partition, offset)`, Silver `event_id`, Gold `(site_id, window_start, window_end)`. Les heures sont en UTC. Les valeurs nulles sont conservées (par exemple `alert_rate` est nul quand une fenêtre n'a aucun capteur).

## J4-J.3 Stratégies d'état

| Élément | Choix | Conséquence |
|---|---|---|
| Déduplication Silver | `event_id` avec watermark, état conservé 30 s | Un doublon revenant après plus de 30 s n'est pas détecté. Limite connue de J2. |
| Gold fixe | watermark 15 s, fenêtre 20 s, mode `append` | Une fenêtre n'est écrite qu'après le passage du watermark, donc jamais de résultat partiel. En contrepartie, le résultat est visible avec un retard d'au moins 15 s. |
| Gold glissant | fenêtre 60 s, pas 20 s | Chaque événement compte dans 3 fenêtres. |
| Événement tardif | supprimé silencieusement s'il dépasse le watermark | Aucun compteur de rejet pour ces événements : limite assumée. |
| Paramètres | trigger 5 s, plafond 10 000 offsets par lot, 4 partitions de shuffle | Mesurés dans le benchmark J4-G. |

L'état Spark est dans `checkpoints/<requête>`, séparé pour chaque requête. Les nouveaux calculs n'ont pas touché aux checkpoints existants.

## J4-J.4 Rétention et stockage durable

| Donnée | Local (mesuré) | Cible production (proposition) | Raison |
|---|---|---|---|
| Topics Kafka | 24 h | 7 jours | Laisser le temps de réparer et de rejouer après une panne de week-end. |
| Bronze, Rejects | illimité (disque local) | 30 jours puis archivage | Source de rejeu et d'enquête sur les messages invalides. |
| Silver | illimité | 90 jours | Reprise des agrégats, audit. |
| Gold | illimité | 1 an | Faible volume, utile pour les tendances. |

Local : les sorties et les checkpoints sont sur le disque du poste (dossier monté dans `lab`). Production : un stockage objet ou distribué avec réplication pour `output/` et `checkpoints/`, car sans checkpoint, avec `startingOffsets=earliest`, Spark relirait tout Kafka et dupliquerait les lignes déjà écrites. Il faudrait alors supprimer sorties et checkpoints ensemble avant de rejouer. Ce scénario n'a pas été testé.

## J4-J.5 Kafka : réplication et quorum

| | Local (réel) | Production (cible) |
|---|---|---|
| Brokers | 1 (rôles broker + controller) | au moins 3 |
| Quorum KRaft | `1@kafka:9093` : un seul votant | 3 contrôleurs : tolère la perte de 1 |
| Facteur de réplication | 1 | 3 |
| `min.insync.replicas` | non applicable | 2, avec `acks=all` côté producteur |
| Élection non propre | non applicable | désactivée |

**Le montage local n'est pas hautement disponible** : si le broker ou son volume disparaît, les messages dans Kafka sont perdus. Les tests de reprise (J4-H) ont porté sur l'arrêt et le redémarrage de Spark, pas sur une panne de Kafka.

## J4-J.6 Sécurité

Local : écoute `PLAINTEXT`, sans authentification ; le broker n'est pas publié sur l'hôte (réseau Docker interne), seule l'interface Spark (4040) est exposée sur `127.0.0.1`. Acceptable pour un poste de TP, pas pour la production.

Production : listeners TLS (`SASL_SSL`), authentification SASL/SCRAM ou mTLS, ACL par rôle : producteurs en écriture sur leur topic seulement ; Spark en lecture sur les deux topics et son groupe ; l'outil de lag en lecture seule (`lag-check`, déjà en consumer lecture seule). Secrets hors du dépôt, accès au stockage des sorties limité au compte du pipeline.

## J4-J.7 Supervision

Local (réalisé) : `metrics/*.jsonl` (progression de chaque requête), `lag.py` (retard par partition), `reconcile.py` (Gold fixe contre recalcul batch : 201 fenêtres identiques sur 201), `audit_h.py` (unicité), `dashboard.py` (fraîcheur des données, requêtes, présence des sites).

Production (cible) : exporter ces mêmes signaux vers une plateforme de métriques, avec alertes sur : retard du consommateur, âge du dernier commit Gold, requête sans lot, partitions sous-répliquées, site silencieux. Limite constatée : les métriques actuelles ne distinguent pas un flux au repos d'une requête arrêtée (J4-I.5) ; il faudrait un signal de vie régulier.

## J4-J.8 Objectifs RTO et RPO

**Mesuré en local (J4-H, 2026-12-11, UTC)** : arrêt de Spark à 04:11:43 ; redémarrage lancé à 04:13:37 (délai de 1 min 54 s, humain) ; premiers lots à 04:17:18 (démarrage de Spark : 3 min 41 s) ; retard nul à 04:17:39 (rattrapage : 21 s). Soit **4 min 02 s** entre le redémarrage et le retard nul, **5 min 56 s** entre l'arrêt et le retard nul. Comptes : 7 800 messages produits = 7 800 uniques dans Bronze = 7 800 dans Silver, 0 doublon.

| Objectif | Local | Production (cible) | Motif |
|---|---|---|---|
| **RPO** | 0 message perdu à l'arrêt de Spark (mesuré) | 0 pour les données acquittées par Kafka | Kafka conserve les messages pendant la rétention ; avec RF 3, `acks=all` et `min.insync.replicas=2`, un accusé signifie 2 copies. En local (RF 1), la perte du disque Kafka perdrait tout. |
| **RTO** | ≤ 6 min, redémarrage manuel (mesuré : 5 min 56 s) | ≤ 2 min | Le démarrage de Spark (3 min 41 s en local) domine ; un superviseur de redémarrage automatique supprime le délai humain (1 min 54 s), et un démarrage plus court est à vérifier : non mesuré. |

Les cibles de production sont des objectifs motivés, pas des mesures. Garanties de livraison : le rejeu depuis les offsets Kafka plus l'écriture atomique des fichiers donnent des sorties sans doublon dans nos tests ; ce n'est pas un « exactement une fois » de bout en bout, car la déduplication Silver est limitée à 30 s (J4-J.3).

## J4-J.9 Local contre production

| Sujet | Local | Production |
|---|---|---|
| Kafka | 1 broker, RF 1, sans sécurité | 3 brokers/contrôleurs, RF 3, TLS/SASL/ACL |
| Spark | 1 conteneur, local | cluster avec redémarrage automatique des requêtes |
| Sorties et checkpoints | disque du poste | stockage répliqué |
| Supervision | fichiers et page statique | métriques centralisées et alertes |
| Preuves | benchmark jusqu'à 100 msg/s, 0 perte, 0 doublon, p95 d'âge d'événement de 4,8 à 5,5 s | à re-mesurer sur le matériel cible |