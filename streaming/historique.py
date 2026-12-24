"""Historique : topics « transactions » et « alertes » vers Iceberg Bronze, toutes les 30 s."""
import argparse

from streaming import bronze
from streaming.kafka import ALERTES, TRANSACTIONS, checkpoint, lire_topic, verifier_topic
from streaming.session import VERROU_BRONZE, attendre_arret, creer_session, verrouiller


def ecrire_transactions(lot, numero):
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


def ecrire_alertes(lot, numero):
    """La détection peut renvoyer une alerte après une relance : MERGE sur (tx_id, regle)."""
    lot.persist()
    try:
        valides, rejets = bronze.separer(lot, bronze.SCHEMA_ALERTES, bronze.OBLIGATOIRES_ALERTES)
        nb_valides, nb_rejets = valides.count(), rejets.count()
        bronze.fusionner(valides, bronze.ALERTES, ("tx_id", "regle"))
        print(f"alertes, lot {numero} : {nb_valides} reçues, {nb_rejets} illisibles", flush=True)
    finally:
        lot.unpersist()


FLUX = [  # topic, checkpoint, table, écriture
    (TRANSACTIONS, "historique", bronze.TABLE, ecrire_transactions),
    (ALERTES, "historique_alertes", bronze.ALERTES, ecrire_alertes),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--intervalle", type=int, default=30, help="secondes entre deux lots")
    args = parser.parse_args()

    spark = creer_session("paytanja-historique")
    verrou = verrouiller(spark, VERROU_BRONZE)  # à garder jusqu'à la fin
    for topic, nom, table, _ in FLUX:
        if verifier_topic(topic, nom) and not spark.catalog.tableExists(table):
            raise SystemExit(f"Checkpoint présent mais table {table} absente : lancer make reset.")
    bronze.creer_tables(spark)

    for topic, nom, _, ecrire in FLUX:
        (
            lire_topic(spark, topic).writeStream.queryName(nom)
            .foreachBatch(ecrire)
            .option("checkpointLocation", checkpoint(nom).as_uri())
            .trigger(processingTime=f"{args.intervalle} seconds")
            .start()
        )
    print(f"Historique démarré, un lot toutes les {args.intervalle} s. Ctrl+C pour arrêter.", flush=True)
    attendre_arret(spark)
    del verrou


if __name__ == "__main__":
    main()
