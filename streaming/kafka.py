"""Accès à Kafka commun aux programmes : lecture par Spark, checkpoints, position des topics."""
import json

from confluent_kafka import Consumer, TopicCollection, TopicPartition
from confluent_kafka.admin import AdminClient
from pyspark.sql import functions as F

from generateur.producteur import BOOTSTRAP
from streaming.session import CHECKPOINTS

TRANSACTIONS = "transactions"
ALERTES = "alertes"
CLIENT = {"bootstrap.servers": BOOTSTRAP, "broker.address.family": "v4"}


def checkpoint(nom):
    return CHECKPOINTS / nom


def a_deja_lu(nom):
    """True si le checkpoint contient au moins un lot commencé."""
    return any(checkpoint(nom).glob("offsets/[0-9]*"))


def verifier_topic(topic, nom):
    """Refuse de reprendre si le topic a été recréé sans effacer le checkpoint.

    Le checkpoint retient les offsets déjà lus : sur un topic neuf, la reprise sauterait
    des messages sans erreur visible. Retourne True s'il s'agit d'une reprise.
    """
    admin = AdminClient(CLIENT)  # à garder jusqu'à la réponse, sinon la requête est annulée
    description = admin.describe_topics(TopicCollection([topic]), request_timeout=15)[topic].result()
    actuel = str(description.topic_id)
    fichier = CHECKPOINTS / f"{nom}.topic_id"
    if a_deja_lu(nom):
        if not fichier.exists() or fichier.read_text() != actuel:
            raise SystemExit(f"Topic {topic} recréé depuis le dernier checkpoint : lancer make reset.")
        return True
    CHECKPOINTS.mkdir(exist_ok=True)
    fichier.write_text(actuel)
    return False


def lire_topic(spark, topic):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", topic)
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


def consommateur():
    """Client Python, indépendant de Spark, pour les vérifications et les mesures."""
    return Consumer({**CLIENT, "group.id": "paytanja-verification", "enable.auto.commit": False})


def bornes(client, topic):
    """{partition: (premier offset, offset de fin)}"""
    partitions = client.list_topics(topic, timeout=15).topics[topic].partitions
    return {p: client.get_watermark_offsets(TopicPartition(topic, p), timeout=15) for p in partitions}


def retard(nom, topic):
    """Nombre de messages non couverts par le dernier lot validé, ou None si aucun lot."""
    faits = [int(f.name) for f in checkpoint(nom).glob("commits/[0-9]*") if f.name.isdigit()]
    if not faits:
        return None
    lus = json.loads((checkpoint(nom) / "offsets" / str(max(faits))).read_text().splitlines()[-1])[topic]
    client = consommateur()
    fins = {p: fin for p, (_, fin) in bornes(client, topic).items()}
    client.close()
    return sum(fins.values()) - sum(lus.values())
