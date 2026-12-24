"""Compare Bronze à Kafka : aucun tx_id manquant, aucun en double, rejets bien comptés.

Kafka est relu avec un client Python, sans Spark, pour que la vérification soit
indépendante du code vérifié. À lancer quand l'historique a rattrapé le topic.
"""
import json
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition

from generateur.producteur import BOOTSTRAP, TOPIC
from streaming import bronze
from streaming.session import creer_session


def consommateur():
    return Consumer({"bootstrap.servers": BOOTSTRAP, "broker.address.family": "v4",
                     "group.id": "paytanja-verification", "enable.auto.commit": False})


def bornes(client):
    """{partition: (premier offset, offset de fin)}"""
    partitions = client.list_topics(TOPIC, timeout=15).topics[TOPIC].partitions
    return {p: client.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=15) for p in partitions}


def tx_id_valide(valeur):
    """Retourne le tx_id, ou None si le message doit être rejeté."""
    try:
        tx = json.loads(valeur)
        datetime.fromisoformat(tx["ts"])
        float(tx["montant"])
        return tx["tx_id"] if tx["carte_id"] else None
    except (ValueError, KeyError, TypeError):
        return None


def lire_kafka():
    """Relit tout le topic. Retourne la liste des tx_id valides et le nombre de rejetés."""
    client = consommateur()
    limites = bornes(client)
    client.assign([TopicPartition(TOPIC, p, debut) for p, (debut, _) in limites.items()])
    restantes = {p for p, (debut, fin) in limites.items() if fin > debut}
    ids, rejets = [], 0
    while restantes:
        messages = client.consume(5000, timeout=15)
        if not messages:
            raise SystemExit("Kafka ne répond plus pendant la vérification.")
        for m in messages:
            if m.error():
                raise SystemExit(f"Erreur Kafka : {m.error()}")
            fin = limites[m.partition()][1]
            if m.offset() < fin:
                tx_id = tx_id_valide(m.value())
                if tx_id is None:
                    rejets += 1
                else:
                    ids.append(tx_id)
            if m.offset() >= fin - 1:
                restantes.discard(m.partition())
    client.close()
    return ids, rejets


def comparer(spark):
    ids_kafka, rejets_kafka = lire_kafka()
    table = spark.table(bronze.TABLE)
    total, distincts = table.selectExpr("count(*)", "count(DISTINCT tx_id)").first()
    ids_bronze = {l.tx_id for l in table.where("kafka_offset IS NOT NULL").select("tx_id").collect()}
    rejets_bronze = spark.table(bronze.REJETS).count()
    bilan = {
        "Kafka : messages valides": len(ids_kafka),
        "Kafka : tx_id distincts": len(set(ids_kafka)),
        "Kafka : JSON invalides": rejets_kafka,
        "Bronze : tx_id venus de Kafka": len(ids_bronze),
        "Bronze : lignes d'amorçage": table.where("kafka_offset IS NULL").count(),
        "Bronze : messages écartés": rejets_bronze,
        "tx_id manquants dans Bronze": len(set(ids_kafka) - ids_bronze),
        "tx_id absents de Kafka": len(ids_bronze - set(ids_kafka)),
        "tx_id en double dans Bronze": total - distincts,
    }
    for nom, valeur in bilan.items():
        print(f"{nom:<32}{valeur:>9}")
    reussi = (total == distincts and ids_bronze == set(ids_kafka) and rejets_bronze == rejets_kafka)
    print("RÉUSSI" if reussi else "ÉCHEC", flush=True)
    return reussi


def main():
    spark = creer_session("paytanja-verification")
    reussi = comparer(spark)
    spark.stop()
    raise SystemExit(0 if reussi else 1)


if __name__ == "__main__":
    main()
