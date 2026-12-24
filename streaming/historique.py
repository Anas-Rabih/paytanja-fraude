"""Historique : topic Kafka « transactions » vers Iceberg Bronze, toutes les 30 s."""
import argparse
import signal

from confluent_kafka import TopicCollection
from confluent_kafka.admin import AdminClient
from pyspark.sql import functions as F

from generateur.producteur import BOOTSTRAP, TOPIC
from streaming import bronze
from streaming.session import CHECKPOINTS, creer_session, verrouiller_bronze

CHECKPOINT = CHECKPOINTS / "historique"
TOPIC_ID = CHECKPOINTS / "historique.topic_id"


def verifier_coherence(spark):
    """Refuse de démarrer si Kafka ou Bronze a été effacé sans le checkpoint.

    Le checkpoint retient les offsets déjà lus. Avec un topic recréé ou une table vidée,
    la reprise sauterait des messages sans erreur visible.
    """
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "broker.address.family": "v4"})
    topic = admin.describe_topics(TopicCollection([TOPIC]), request_timeout=15)[TOPIC].result()
    actuel = str(topic.topic_id)
    if any(CHECKPOINT.glob("offsets/[0-9]*")):
        connu = TOPIC_ID.read_text() if TOPIC_ID.exists() else None
        if connu != actuel:
            raise SystemExit("Le topic a été recréé depuis le dernier checkpoint : lancer make reset.")
        if not spark.catalog.tableExists(bronze.TABLE):
            raise SystemExit("Checkpoint présent mais table Bronze absente : lancer make reset.")
    else:
        CHECKPOINTS.mkdir(exist_ok=True)
        TOPIC_ID.write_text(actuel)


def lire_kafka(spark):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")  # premier lancement ; ensuite, le checkpoint décide
        .option("maxOffsetsPerTrigger", 200_000)  # borne la mémoire lors d'un rattrapage
        .load()
        .select(
            F.col("value").cast("string").alias("valeur"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
        )
    )


def ecrire_lot(lot, numero):
    """Spark ne valide le lot dans le checkpoint qu'après le retour de cette fonction.

    Un arrêt avant cette validation fait rejouer le lot entier : le MERGE l'absorbe.
    """
    lot.persist()  # plusieurs lectures du lot, une seule lecture de Kafka
    try:
        valides, rejets = bronze.separer(lot)
        nb_valides, nb_rejets = valides.count(), rejets.count()
        bronze.fusionner(valides)
        if nb_rejets:
            bronze.enregistrer_rejets(rejets)
        print(f"lot {numero} : {nb_valides} valides, {nb_rejets} écartés", flush=True)
    finally:
        lot.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--intervalle", type=int, default=30, help="secondes entre deux lots")
    args = parser.parse_args()

    spark = creer_session("paytanja-historique")
    verrou = verrouiller_bronze(spark)  # à garder jusqu'à la fin
    verifier_coherence(spark)
    bronze.creer_tables(spark)

    requete = (
        lire_kafka(spark).writeStream.queryName("historique")
        .foreachBatch(ecrire_lot)
        .option("checkpointLocation", CHECKPOINT.as_uri())
        .trigger(processingTime=f"{args.intervalle} seconds")
        .start()
    )
    demande = {"arret": False}
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: demande.update(arret=True))
    print(f"Historique démarré, un lot toutes les {args.intervalle} s. Ctrl+C pour arrêter.", flush=True)
    while not demande["arret"] and not requete.awaitTermination(1):
        pass
    requete.stop()
    spark.stop()
    del verrou


if __name__ == "__main__":
    main()
