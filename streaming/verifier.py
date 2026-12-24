"""Compare Bronze à Kafka : aucun tx_id ni alerte manquant ou en double, rejets bien comptés.

Kafka est relu avec un client Python, sans Spark, pour que la vérification soit
indépendante du code vérifié. À lancer quand l'historique a rattrapé le topic.
"""
import json
from datetime import datetime

from confluent_kafka import TopicPartition

from streaming import bronze
from streaming.kafka import ALERTES, TRANSACTIONS, bornes, consommateur
from streaming.session import creer_session


def tx_id_valide(valeur):
    """Retourne le tx_id, ou None si le message doit être rejeté."""
    try:
        tx = json.loads(valeur)
        datetime.fromisoformat(tx["ts"])
        float(tx["montant"])
        return tx["tx_id"] if tx["carte_id"] else None
    except (ValueError, KeyError, TypeError):
        return None


def lire_kafka(topic):
    """Relit tout le topic avec un client Python. Retourne les messages dans l'ordre de lecture."""
    client = consommateur()
    limites = bornes(client, topic)
    client.assign([TopicPartition(topic, p, debut) for p, (debut, _) in limites.items()])
    restantes = {p for p, (debut, fin) in limites.items() if fin > debut}
    lus = []
    while restantes:
        messages = client.consume(5000, timeout=15)
        if not messages:
            raise SystemExit("Kafka ne répond plus pendant la vérification.")
        for m in messages:
            if m.error():
                raise SystemExit(f"Erreur Kafka : {m.error()}")
            fin = limites[m.partition()][1]
            if m.offset() < fin:
                lus.append(m)
            if m.offset() >= fin - 1:
                restantes.discard(m.partition())
    client.close()
    return lus


def comparer(spark):
    ids = [tx_id_valide(m.value()) for m in lire_kafka(TRANSACTIONS)]
    ids_kafka = [i for i in ids if i is not None]
    rejets_kafka = len(ids) - len(ids_kafka)
    table = spark.table(bronze.TABLE)
    total, distincts = table.selectExpr("count(*)", "count(DISTINCT tx_id)").first()
    ids_bronze = {l.tx_id for l in table.where("kafka_offset IS NOT NULL").select("tx_id").collect()}
    rejets_bronze = spark.table(bronze.REJETS).count()

    alertes = [json.loads(m.value()) for m in lire_kafka(ALERTES)]
    alertes_kafka = {(a["tx_id"], a["regle"]) for a in alertes}
    alertes_bronze = [(l.tx_id, l.regle) for l in spark.table(bronze.ALERTES).collect()]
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
        "Kafka : alertes reçues": len(alertes),
        "Kafka : alertes distinctes": len(alertes_kafka),
        "Bronze : alertes": len(alertes_bronze),
    }
    for nom, valeur in bilan.items():
        print(f"{nom:<32}{valeur:>9}")
    reussi = (total == distincts and ids_bronze == set(ids_kafka) and rejets_bronze == rejets_kafka
              and sorted(alertes_bronze) == sorted(alertes_kafka))
    print("RÉUSSI" if reussi else "ÉCHEC", flush=True)
    return reussi


def main():
    spark = creer_session("paytanja-verification")
    reussi = comparer(spark)
    spark.stop()
    raise SystemExit(0 if reussi else 1)


if __name__ == "__main__":
    main()
