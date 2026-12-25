"""DAG quotidien : Bronze -> Silver -> contrôle qualité -> Gold.

Airflow planifie et surveille, il ne calcule rien : chaque tâche lance un programme du projet
avec le Python du projet (.venv). Airflow a le sien (.venv-airflow), car leurs dépendances
sont différentes.
"""
import shlex
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

RACINE = Path(__file__).resolve().parent.parent


def tache(nom, module, **options):
    return BashOperator(
        task_id=nom,
        # {{ ds }} : premier jour de l'intervalle, donc la veille du lancement
        bash_command=f"cd {shlex.quote(str(RACINE))} && exec .venv/bin/python -u -m {module} {{{{ ds }}}}",
        execution_timeout=timedelta(minutes=20),
        **options,
    )


with DAG(
    dag_id="pipeline_paytanja",
    description="Bronze -> Silver -> contrôle qualité -> Gold, chaque nuit à 00:30 UTC pour la veille",
    # Pas "@daily" : en Airflow 3, il donnerait à ds le jour du lancement
    schedule=CronDataIntervalTimetable("30 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 21, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
) as dag:
    silver = tache("silver", "jobs.silver")
    # Relancer le contrôle sur les mêmes données donnerait le même refus
    controle = tache("controle_qualite", "jobs.controle_qualite", retries=0)
    kpi = tache("gold_kpi", "jobs.gold")
    moyenne = tache("gold_moyenne_carte", "jobs.moyenne_carte")

    # À la suite, jamais en parallèle : un seul programme écrit à la fois, et une seule JVM en mémoire
    silver >> controle >> kpi >> moyenne
