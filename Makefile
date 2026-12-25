PY := .venv/bin/python
TOPICS := docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092

.PHONY: install up topics schema describe generer lire historique amorcer moyenne detection alertes carte latence verifier batch kpi evaluation demo-qualite install-airflow airflow test test-airflow test-reprise test-reprise-detection test-reprise-cassandra reset down

install: .venv/.ok            ## Environnement Python
.venv/.ok: requirements.txt
	python3.12 -m venv .venv
	.venv/bin/pip install -q -r requirements.txt
	touch $@

install-airflow: .venv-airflow/.ok ## Environnement d'Airflow, séparé, versions fixées par ses contraintes officielles
.venv-airflow/.ok: airflow/requirements.txt
	python3.12 -m venv .venv-airflow
	.venv-airflow/bin/pip install -q -r airflow/requirements.txt
	touch $@

up: install                   ## Tout démarrer (Kafka, Cassandra, topics, table)
	docker compose --profile kafka --profile cassandra up -d --wait --wait-timeout 420
	$(MAKE) topics schema

topics:                       ## Créer les topics (relançable)
	$(TOPICS) --create --if-not-exists --topic transactions --partitions 6 --replication-factor 3 --config min.insync.replicas=2
	$(TOPICS) --create --if-not-exists --topic alertes --partitions 6 --replication-factor 3 --config min.insync.replicas=2

schema:                       ## Créer la table Cassandra (relançable)
	docker exec -i cassandra-1 cqlsh < cassandra/schema.cql

describe:                     ## Leaders, répliques et ISR
	$(TOPICS) --describe --topic transactions

generer: install              ## Envoyer les paiements (Ctrl+C pour arrêter)
	$(PY) -m generateur.producteur

lire:                         ## Afficher 10 messages du topic
	docker exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:19092 --topic transactions --max-messages 10 --timeout-ms 20000

historique: install           ## Kafka vers Iceberg Bronze (Ctrl+C pour arrêter)
	$(PY) -m streaming.historique

amorcer: install              ## 3 jours passés dans Bronze (historique arrêté)
	$(PY) -m generateur.amorcage

moyenne: install              ## Jours passés de Bronze pas encore traités, jusqu'à la moyenne par carte
	$(PY) -m jobs.batch

batch: install                ## Un jour, de Bronze à Gold : make batch DATE=2026-12-24
	$(PY) -m jobs.batch "$(DATE)"

kpi: install                  ## Indicateurs d'un jour : make kpi DATE=2026-12-24
	@$(PY) -m jobs.kpi "$(DATE)"

evaluation: install          ## Précision et rappel des règles : make evaluation DATE=2026-12-24
	@$(PY) -m jobs.evaluation "$(DATE)"

demo-qualite: install         ## Une donnée invalide bloque Gold (warehouse temporaire)
	$(PY) -m jobs.demo_qualite

airflow: install install-airflow ## Airflow sur http://127.0.0.1:8080 (Ctrl+C pour arrêter)
	./airflow/lancer.sh

detection: install            ## Règles montant et rafale vers le topic alertes (Ctrl+C pour arrêter)
	$(PY) -m streaming.detection

alertes:                      ## Afficher 10 alertes du topic
	docker exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:19092 --topic alertes --from-beginning --max-messages 10 --timeout-ms 20000 --property print.key=true

carte: install                ## 20 dernières transactions : make carte CARTE=C0042
	@$(PY) -m streaming.carte "$(CARTE)"

latence: install              ## p50, p95 et max sur 5 min (générateur et détection en marche)
	$(PY) -m streaming.latence

verifier: install             ## Comparer Bronze à Kafka
	$(PY) -m streaming.verifier

test-reprise: install         ## Arrêts brutaux pendant un envoi (conteneurs démarrés)
	$(PY) -m tests.reprise

test-reprise-detection: install ## kill -9 de la détection pendant un envoi
	$(PY) -m tests.reprise_detection

test-reprise-cassandra: install ## kill -9 pendant l'écriture vers Cassandra
	$(PY) -m tests.reprise_cassandra

test: install                 ## Tests sans Docker
	$(PY) -m pytest -q

test-airflow: install-airflow ## Tests du DAG, avec le Python d'Airflow
	@dossier=$$(mktemp -d); trap 'rm -rf "$$dossier"' EXIT; \
	AIRFLOW_HOME_ESSAI=$$dossier bash -c 'source airflow/env.sh && python tests_airflow/test_dag.py -v'

reset: install                ## Effacer Kafka, checkpoints, warehouse et table Cassandra (demande confirmation)
	$(PY) -m streaming.reset

down:                         ## Tout arrêter (efface Kafka et Cassandra : faire ensuite make reset)
	docker compose --profile kafka --profile cassandra down
