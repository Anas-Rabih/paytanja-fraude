# PayTanja : contexte pour Claude Code

Mini-projet Big Data (Pr. H. Zili), en binôme (Anas, Oussama). Rendu avant le 10 janvier 2027.
Énoncé : https://hzili.notion.site/mini-projet-paytanja
Cours : https://hzili.notion.site/big-data-clusters-distribues
Cahier des charges : [docs/cahier-des-charges.md](docs/cahier-des-charges.md)

## Règles de travail

- Une étape à la fois. Une étape est finie quand son test d'acceptation passe avec les vrais conteneurs.
- Un commit par fonctionnalité. Demander avant de pousser.
- Expliquer chaque choix : les deux membres doivent défendre tout le code en soutenance.
- Tenir à jour dans le README les limites connues et la déclaration d'usage de l'IA.
- `fraude_injectee` sert à l'évaluation, jamais aux règles.

## Versions imposées par le cours

Spark 4.1.x, Iceberg 1.12.0 (`iceberg-spark-runtime-4.1_2.13`), Kafka 4.4.0, Cassandra 5.0, Airflow 3.3.x, Python 3.12, Java 17 ou 21.

## Décisions

- Deux traitements Spark : détection (micro-batch 1 s ; alertes et Cassandra) et historique (30 s ; topics `transactions` et `alertes` vers Bronze).
- Règle montant : `montant > 10 x moyenne_carte`, moyenne Gold relue dans `foreachBatch`.
- Règle rafale : plus de 5 transactions en 1 min, fenêtre glissante (pas 10 s), mode `update`, watermark 2 min.
- Alerte : `tx_id`, règle, score. Dédoublonnage sur (`tx_id`, règle), car le puits Kafka est at-least-once.
- Bronze : dédoublonner le lot, puis `MERGE` sur `tx_id`. Catalogue `hadoop`, chemin absolu, un seul programme écrit par table.
- Cassandra : `PRIMARY KEY ((carte_id), ts, tx_id)`, `ts DESC`, TTL 7 jours. RF 1 en TP ; RF 3 et `LOCAL_QUORUM` en production. Écriture par une requête séparée de la détection, relancée seule en cas de panne.
- Moyenne Gold : exclure les transactions ayant déclenché une alerte, sans lire `fraude_injectee`.
- Airflow 3 : `@daily` donne à `ds` le jour du lancement ; utiliser `CronDataIntervalTimetable` pour traiter la veille.
- Silver et Gold : `overwrite` filtré sur le jour, jamais `overwritePartitions()`. Verrou `.batch.verrou`. Les programmes Gold revérifient la qualité avant d'écrire.
- Moyenne Gold : une partition par jour ; la détection lit le jour le plus récent.
- Airflow : lancer par `airflow/lancer.sh`, pas `airflow standalone` (port 8793 ouvert sur le réseau).
- Rappel de la rafale : mesurer par transaction et par rafale.
- `jobs/evaluation.py` est le seul programme qui utilise `fraude_injectee`. Il ne compte que les paiements faits pendant que la détection tournait (`checkpoints/detection_activite`). Ne jamais modifier le générateur ni les règles pour améliorer les chiffres.

## Étapes

1. [x] Docker, topics, générateur (validée le 24/12/2026 avec les vrais conteneurs, panne d'un broker comprise)
2. [x] Kafka -> Spark -> Iceberg Bronze, amorçage de l'historique (validée le 24/12/2026, deux `kill -9` compris)
3. [x] Règles et topic `alertes`, latence p95 < 5 s (validée le 24/12/2026 : p95 de 1,71 s, deux `kill -9` compris)
4. [x] Cassandra, test d'arrêt brutal sans perte ni doublon (validée le 24/12/2026 : 0 carte différente sur 500, p95 des alertes de 1,78 s)
5. [x] DAG Airflow, contrôle qualité bloquant, Gold (validée le 25/12/2026 : lancement planifié avec `ds` = la veille, deux exécutions identiques, blocage vérifié dans Airflow)
   - La moyenne Gold doit aussi exclure les montants supérieurs à 10 fois la médiane de la carte, car l'amorçage contient des fraudes sans alerte. Ne jamais lire `fraude_injectee` pour cela.
6. [x] Précision, rappel, analyse critique (validée le 25/12/2026 sur 2 h de flux propre : montant 85,5 % / 100 %, rafale 58,7 % / 65,5 %, 122 rafales détectées sur 122 ; latence p95 de 1,81 s, max de 7,36 s)
7. [ ] Rapport et bonus

## Commandes

`make up`, `make amorcer`, `make moyenne`, `make historique`, `make detection`, `make alertes`, `make carte CARTE=C0042`, `make latence`, `make generer`, `make verifier`, `make batch DATE=2026-12-24`, `make kpi DATE=2026-12-24`, `make evaluation DATE=2026-12-24`, `make demo-qualite`, `make airflow`, `make lire`, `make describe`, `make test`, `make test-airflow`, `make test-reprise`, `make test-reprise-detection`, `make test-reprise-cassandra`, `make reset`, `make down`
