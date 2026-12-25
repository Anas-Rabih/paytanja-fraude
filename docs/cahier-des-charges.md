# Cahier des charges PayTanja

24 déc. 2026 · @anas

## Objectif et périmètre

Le projet détecte les paiements suspects de PayTanja en moins de 5 secondes, garde un historique sans doublon et publie des indicateurs quotidiens. Il se fait en binôme, compte pour 60 % de la note et doit être rendu **avant le 10 janvier 2027**. Toutes les données sont générées.

- **Dans le périmètre :** générateur, Kafka, deux règles en streaming, Cassandra, Iceberg, Airflow, évaluation, README, rapport et démonstration.
- **En bonus, une fois le socle validé :** commerçant à risque, voyage impossible, pseudonymisation, tableau de bord.
- **Hors périmètre :** Flink, modèle MLlib, déploiement cloud, données réelles.

Source : [énoncé du mini-projet](https://hzili.notion.site/mini-projet-paytanja).

## Exigences et critères d’acceptation

Chaque exigence est terminée quand son test passe, pas quand le code est écrit.

| Exigence | Test d’acceptation | Points |
| --- | --- | --- |
| Ingestion Kafka : 6 partitions, réplication 3, clé `carte_id`, `acks=all`, idempotence | `--describe` conforme ; aucun message confirmé perdu quand un broker tombe | 2 |
| Règles « montant anormal » et « rafale », en event time avec watermark | Fraudes injectées visibles dans `alertes` ; latence p95 sous 5 s | 4 |
| Cassandra : 20 dernières transactions d’une carte | Une seule requête, sans `ALLOW FILTERING` ; cohérence justifiée | 2 |
| Iceberg Bronze sans doublon | Après arrêt brutal et relance : `count(*)` = `count(distinct tx_id)`, aucun `tx_id` manquant | 2 |
| DAG Airflow Bronze → Silver → Gold | Deux exécutions du même jour donnent le même Gold ; une donnée invalide bloque Gold | 2 |
| Précision et rappel par règle | Requête Spark sur Silver, analyse critique de 10 lignes | 2 |
| Code, README, installation en une commande | Un clone neuf démarre avec `make up` | 2 |
| Rapport | Choix, mesures et limites expliqués | 4 |

### Règles sur les données

- Au moins 20 transactions par seconde, 500 cartes, 6 villes avec coordonnées, 100 commerçants.
- `fraude_injectee` vaut `null`, `montant` ou `rafale`. Ce champ sert à l’évaluation et n’est **jamais** lu par les règles.
- Une alerte contient `tx_id`, la règle et un score entre 0 et 1.

## Architecture et choix techniques

Le chemin des alertes est séparé de celui de l’historique, pour que les écritures Iceberg ne retardent jamais une alerte.

```mermaid
flowchart TB
    G["Générateur Python<br/>paiements + fraudes injectées"] --> K["Kafka : transactions<br/>6 partitions, réplication 3, clé carte_id"]
    K --> D["Spark : détection<br/>micro-batch 1 s, deux règles"]
    K --> H["Spark : historique<br/>micro-batch 30 s, MERGE"]
    D --> C[("Cassandra<br/>20 dernières par carte")]
    D --> A["Kafka : alertes<br/>en moins de 5 s"]
    H --> B[("Iceberg Bronze<br/>transactions et alertes")]
    A --> B
    B --> S["Airflow : Silver puis Gold<br/>contrôle qualité bloquant"]
    S -. "moyenne par carte, chaque nuit" .-> D
```

La détection relit la moyenne par carte dans `foreachBatch`, donc la mise à jour nocturne est prise en compte sans relance.

| Sujet | Choix | Raison |
| --- | --- | --- |
| Versions | Spark 4.1, Iceberg 1.12.0, Kafka 4.4.0, Cassandra 5.0, Airflow 3.3, Python 3.12 | [Versions retenues par le cours](https://hzili.notion.site/big-data-clusters-distribues) |
| Règle montant | `montant > 10 × moyenne_carte` | Sans état : décision immédiate |
| Règle rafale | Fenêtre glissante de 1 min, pas de 10 s, mode `update`, watermark 2 min | Une fenêtre fixe coupe une rafale en deux ; `append` attendrait le watermark. Limite : une rafale étalée sur 50 à 60 s peut échapper. |
| Bronze | `foreachBatch` : dédoublonnage du lot, puis `MERGE` sur `tx_id` | Une relance ne réinsère rien |
| Catalogue Iceberg | `hadoop`, chemin absolu, un seul programme par table | Condition posée au chapitre 4 |
| Table Cassandra | `PRIMARY KEY ((carte_id), ts, tx_id)`, `ts DESC`, TTL 7 jours | Environ 24 000 lignes par carte : partition petite et bornée |
| Cohérence | TP : RF 1, `ONE`. Production : RF 3, `LOCAL_QUORUM` en lecture et écriture | 2 + 2 > 3, avec un nœud en panne toléré |
| Gold | `overwrite` filtré sur le jour | Relance sans doublon ; `overwritePartitions()` n'effacerait rien si le jour devient vide |

### Structure du dépôt

```text
docker-compose.yml   Makefile   README.md
generateur/          producteur, injection de fraudes, amorçage
streaming/           detection.py, historique.py
jobs/                silver.py, controle_qualite.py, gold.py, evaluation.py
dags/                pipeline_paytanja.py
cassandra/           schema.cql
tests/               règles, doublons, redémarrage
docs/                rapport, schéma
```

## Ce que disent les articles

Les trois travaux lus soutiennent l’architecture du cours et imposent surtout de soigner l’évaluation.

| Article | Ce qu’on retient | Effet sur le projet |
| --- | --- | --- |
| [SCARFF, Carcillo et al., 2017](https://arxiv.org/pdf/1709.08920.pdf) | Même trio Kafka, Spark, Cassandra. Un micro-batch plus long retarde les alertes et dégrade les agrégats par carte. | Micro-batch court pour les alertes, requête séparée pour l’historique |
| [Dal Pozzolo et al., 2017](https://boracchi.faculty.polimi.it/docs/2017_FraudsTNNLS.pdf) | Les fraudes restent très minoritaires (environ 0,2 % dans leurs données). Les enquêteurs ne traitent que peu d’alertes par jour. | Peu de fraudes injectées ; la précision compte autant que le rappel ; pas d’exactitude globale (accuracy) |
| [Survey sur la fraude par carte, 2020](https://arxiv.org/pdf/2010.06479) | Les agrégats par carte (nombre, montant sur une période) sont la base classique et ne demandent aucune étiquette. | Justifie la moyenne par carte et le comptage par minute |

À lire avant de coder : les sections d’architecture de SCARFF, puis les mesures de performance de Dal Pozzolo.

## Planning et répartition

Le socle doit être complet le 6 janvier, ce qui laisse trois jours pour le rapport et la répétition. A et B désignent les deux membres du binôme.

| Dates | Livrable | Qui | À savoir expliquer en soutenance |
| --- | --- | --- | --- |
| 24–25 déc. | Dépôt, `docker-compose.yml`, topics, `make up` | A | Partition, réplication, ISR |
| 26–27 déc. | Générateur, puis flux minimal Kafka → Spark → Bronze | A + B | Clé de message, idempotence du producteur |
| 28–31 déc. | Règles montant et rafale, topic `alertes`, mesure de latence | B | Event time, watermark, mode `update` |
| 1–3 janv. | Cassandra, `MERGE` Bronze, test d’arrêt brutal | A | Checkpoint, exactly-once, R + W > RF |
| 4–5 janv. | DAG Airflow, contrôle qualité, Gold | B | Idempotence, architecture médaillon |
| 6 janv. | Précision, rappel, analyse critique. **Socle figé** | A + B | Pourquoi une règle se trompe |
| 7–8 janv. | Rapport, README, bonus s’il reste du temps | A + B | Chaque choix du tableau technique |
| 9 janv. | Répétition sur la machine locale, rendu | A + B | Démonstration complète |

Un commit par fonctionnalité, et chaque membre relit le code de l’autre avant fusion.

## Risques et questions ouvertes

Le plus gros risque vient des données : avec `producteur.py` tel quel, la règle « rafale » serait inutilisable.

| Risque | Pourquoi | Parade |
| --- | --- | --- |
| Fausses rafales | 20 tx/s sur 500 cartes = 2,4 paiements par carte et par minute. Dans notre simulation de 4 h, 9,6 % des paiements normaux déclenchent la règle. | Espacer les paiements normaux d’une carte (test : 15 à 35 s ; générateur : 14 à 34 s, pour dépasser 20 tx/s) : 0 fausse alerte dans la même simulation. Ajouter ensuite quelques rafales légitimes pour garder une évaluation honnête. |
| Rappel de « rafale » plafonné | La règle attend le 6e paiement de la minute : les premiers d’une rafale ne sont pas signalés. Simulation de 2 h du nouveau générateur : 68 % des transactions de rafale signalées. | Mesurer le rappel par transaction **et** par rafale |
| Pas de moyenne le premier jour | La table Gold est vide au démarrage | Script d’amorçage qui charge quelques jours d’historique dans Bronze |
| Moyenne faussée | Les fraudes gonflent la moyenne de la carte | Exclure du calcul les transactions ayant déclenché une alerte |
| Mauvais jour traité par Airflow | En Airflow 3, `@daily` donne par défaut à `ds` le [jour du lancement](https://airflow.apache.org/docs/apache-airflow/3.4.1/authoring-and-scheduling/timetable.html), pas la veille | Utiliser `CronDataIntervalTimetable` et le tester |
| Alertes en double après relance | L’écriture vers Kafka est at-least-once | Clé (`tx_id`, règle), dédoublonnée dans Iceberg |
| Mémoire de 8 Go | Kafka, Cassandra, Spark et Airflow ensemble | Un seul nœud Cassandra ; Airflow lancé seulement pour le batch |

### À demander au professeur

- [ ] Le socle est annoncé sur 16 points, mais la grille totalise 20 : comment comptent les bonus ?
- [ ] Peut-on espacer les paiements normaux d’une même carte dans le générateur ?
- [ ] Quelle longueur est attendue pour le rapport ?

### Usage de l’IA

L’énoncé demande de le déclarer. Le README indiquera les parties assistées par Claude, et chaque membre doit pouvoir expliquer tout le code rendu.
