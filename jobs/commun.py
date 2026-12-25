"""Lancement commun des traitements quotidiens : date, session Spark, verrou."""
import argparse
import os
from datetime import date

from streaming import bronze
from streaming.session import VERROU_BATCH, WAREHOUSE, creer_session, verrouiller


def ouvrir(nom):
    """Session Spark et verrou. Garder le verrou : il tombe si l'objet est libéré.

    PAYTANJA_WAREHOUSE sert aux essais : il dirige les traitements vers un autre dossier.
    """
    warehouse = os.getenv("PAYTANJA_WAREHOUSE") or WAREHOUSE
    spark = creer_session(f"paytanja-{nom}", warehouse, memoire="1g", taches=4)
    verrou = verrouiller(spark, VERROU_BATCH)
    if not spark.catalog.tableExists(bronze.TABLE):
        raise SystemExit("Bronze est absent : lancer make amorcer d'abord.")
    return spark, verrou


def executer(nom, etape):
    """Point d'entrée d'une étape seule : python -m jobs.silver 2026-12-24 (utilisé par Airflow)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("jour", type=date.fromisoformat, help="AAAA-MM-JJ")
    jour = parser.parse_args().jour
    spark, verrou = ouvrir(nom)
    etape(spark, jour)
    spark.stop()
    del verrou
