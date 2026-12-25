"""Amorçage : 3 jours passés, 2 h par jour, écrits directement dans Bronze.

Donne une moyenne par carte dès le premier jour. Ne passe pas par Kafka : ces paiements
anciens ne doivent pas déclencher d'alertes. Le streaming doit être arrêté.
"""
import json
import tempfile
from datetime import datetime, time, timedelta, timezone
from itertools import takewhile
from pathlib import Path

from pyspark.sql import functions as F

from generateur.simulation import Simulateur
from streaming import bronze
from streaming.session import VERROU_BRONZE, creer_session, verrouiller

NB_JOURS = 3
HEURE_DEBUT = 10  # UTC
DUREE_S = 2 * 3600


def ecrire_jour(chemin, jour, duree=DUREE_S):
    """Simule un jour dans un fichier JSON. Mêmes profils de cartes qu'en temps réel."""
    debut = datetime.combine(jour, time(HEURE_DEBUT), timezone.utc).timestamp()
    with open(chemin, "w", encoding="utf-8") as f:
        for _, tx in takewhile(lambda e: e[0] < debut + duree, Simulateur(debut)):
            f.write(json.dumps(tx, ensure_ascii=False) + "\n")


def deja_amorce(spark, jour):
    """Une ligne sans offset Kafka vient de l'amorçage. Les tx_id étant tirés au hasard,
    le MERGE ne protège pas d'un second amorçage : ce test le fait."""
    return not (spark.table(bronze.TABLE).alias("c")
                .where(bronze.filtre_jours([jour])).where("c.kafka_offset IS NULL").isEmpty())


def charger_jour(spark, jour, duree=DUREE_S):
    with tempfile.TemporaryDirectory() as dossier:
        fichier = Path(dossier, "jour.json")
        ecrire_jour(fichier, jour, duree)
        messages = spark.read.text(str(fichier)).select(
            F.col("value").alias("valeur"),
            F.lit(None).cast("int").alias("kafka_partition"),
            F.lit(None).cast("bigint").alias("kafka_offset"),
            F.lit(None).cast("timestamp").alias("kafka_ts"),
        )
        bronze.fusionner(bronze.separer(messages)[0])  # un commit par jour : tout ou rien


def amorcer(spark, aujourd_hui, duree=DUREE_S):
    bronze.creer_tables(spark)
    for recul in range(NB_JOURS, 0, -1):
        jour = aujourd_hui - timedelta(days=recul)
        if deja_amorce(spark, jour):
            print(f"{jour} : déjà amorcé, ignoré")
            continue
        charger_jour(spark, jour, duree)
        nb = spark.table(bronze.TABLE).alias("c").where(bronze.filtre_jours([jour])).count()
        print(f"{jour} : amorcé, {nb} transactions ce jour dans Bronze", flush=True)


def main():
    spark = creer_session("paytanja-amorcage")
    verrou = verrouiller(spark, VERROU_BRONZE)
    amorcer(spark, datetime.now(timezone.utc).date())
    spark.stop()
    del verrou


if __name__ == "__main__":
    main()
