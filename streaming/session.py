"""Réglages communs à tous les programmes Spark : versions, chemins, session, verrou."""
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pyspark
from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession

RACINE = Path(__file__).resolve().parent.parent  # absolu, quel que soit le dossier de lancement
WAREHOUSE = RACINE / "lakehouse"
CHECKPOINTS = RACINE / "checkpoints"
VERROU_BRONZE = RACINE / ".bronze.verrou"
VERROU_DETECTION = RACINE / ".detection.verrou"
VERROU_BATCH = RACINE / ".batch.verrou"  # Silver et Gold

CATALOGUE = "paytanja"
RELANCE_S = 5
PAQUETS = ",".join([
    # même version que PySpark : le connecteur utilise des classes internes de Spark
    f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}",
    "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0",
])


def verifier_java():
    """Spark 4.1 demande Java 17 ou 21. Un Java plus récent échoue avec une erreur obscure."""
    java = Path(os.environ["JAVA_HOME"], "bin/java") if os.getenv("JAVA_HOME") else shutil.which("java")
    if not java or not Path(java).exists():
        raise SystemExit("Java introuvable : installer Java 17 ou 21 et définir JAVA_HOME.")
    sortie = subprocess.run([java, "-version"], capture_output=True, text=True).stderr
    version = re.search(r'version "(\d+)', sortie)
    if not version or version[1] not in ("17", "21"):
        raise SystemExit(f"Java 17 ou 21 requis, trouvé : {sortie.splitlines()[0]}. Corriger JAVA_HOME.")


def creer_session(nom, warehouse=WAREHOUSE, memoire="2g", taches=6):
    verifier_java()
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"  # rien n'est exposé sur le réseau
    os.environ["PYSPARK_PYTHON"] = sys.executable  # le Python du venv, pas celui du système
    catalogue = f"spark.sql.catalog.{CATALOGUE}"
    spark = (
        SparkSession.builder.appName(nom)
        .master(f"local[{taches}]")  # 6 : une tâche par partition Kafka
        .config("spark.driver.memory", memoire)
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", PAQUETS)
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(catalogue, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{catalogue}.type", "hadoop")
        .config(f"{catalogue}.warehouse", Path(warehouse).resolve().as_uri())
        # toujours relire le dernier snapshot : la moyenne est mise à jour par un autre programme
        .config(f"{catalogue}.cache-enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def verrouiller(spark, chemin):
    """Garantit un seul programme à la fois : un seul écrit dans Bronze (condition du
    catalogue hadoop), un seul dans Silver et Gold, une seule détection utilise ses checkpoints.

    Le verrou est pris par la JVM, car c'est elle qui écrit : si Python meurt seul,
    il reste tenu. Le système le libère à la mort de la JVM, même après kill -9.
    Garder la valeur retournée : le verrou tombe si l'objet est libéré.
    """
    canal = spark._jvm.java.io.RandomAccessFile(str(chemin), "rw").getChannel()
    verrou = canal.tryLock()
    if verrou is None:
        raise SystemExit(f"Un autre programme tient {chemin.name} : l'arrêter d'abord.")
    return canal, verrou


def attendre_arret(spark, essentielles=(), relancer=None, battre=lambda: None):
    """Laisse tourner les requêtes jusqu'à Ctrl+C. Si l'une échoue, l'erreur arrête tout.

    Exception : si relancer est donné et que les requêtes essentielles tournent encore,
    relancer() est appelée toutes les 5 s jusqu'à ce qu'elle retourne True.
    battre() est appelée environ chaque seconde, tant que l'arrêt n'est pas demandé.
    """
    def essentielles_actives():
        return set(essentielles) <= {q.name for q in spark.streams.active}

    prochaine_relance = None
    demande = {"arret": False}
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: demande.update(arret=True))
    while not demande["arret"]:
        battre()
        try:
            if spark.streams.awaitAnyTermination(1):
                break
        except StreamingQueryException:
            if relancer is None or not essentielles_actives():
                raise
            spark.streams.resetTerminated()  # sinon la même erreur ressort à chaque appel
            if not essentielles_actives():  # tombée entre les deux lignes, donc oubliée aussi
                raise
            prochaine_relance = time.monotonic() + RELANCE_S
        if prochaine_relance and time.monotonic() >= prochaine_relance:
            prochaine_relance = None if relancer() else time.monotonic() + RELANCE_S
    for requete in spark.streams.active:
        requete.stop()
    spark.stop()
