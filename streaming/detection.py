"""Détection : deux règles sur « transactions », alertes dans le topic « alertes ».

Une requête par règle, avec un lot par seconde. Séparée de l'historique : une écriture
Iceberg lente ne retarde jamais une alerte. Une troisième requête écrit les transactions
dans Cassandra ; si elle échoue, elle est relancée sans arrêter les règles.
"""
import json
import time

from confluent_kafka import Producer

from generateur.producteur import BOOTSTRAP, CONFIG
from jobs import moyenne_carte
from streaming import activite, cassandra, regles
from streaming.kafka import ALERTES, TRANSACTIONS, checkpoint, lire_topic, verifier_topic
from streaming.session import VERROU_DETECTION, attendre_arret, creer_session, verrouiller

VERIFICATION_S = 60
MEMOIRE_ALERTES = 50_000


class Moyennes:
    """Moyennes par carte gardées en cache, rechargées seulement si la table a changé."""

    def __init__(self):
        self.version = None
        self.table = None
        self.prochaine_verification = 0

    def lire(self, spark):
        if time.monotonic() >= self.prochaine_verification:
            self.prochaine_verification = time.monotonic() + VERIFICATION_S
            # Chaque commit Iceberg crée un snapshot : son numéro suffit à voir un changement
            version = spark.sql(
                f"SELECT snapshot_id FROM {moyenne_carte.TABLE}.refs WHERE name = 'main'").first()[0]
            if version != self.version:
                if self.table is not None:
                    self.table.unpersist(True)  # avant la relecture, sinon Spark rend l'ancien cache
                self.table = moyenne_carte.derniere(spark).select("carte_id", "moyenne").persist()
                print(f"moyennes chargées : {self.table.count()} cartes", flush=True)
                self.version = version
        return self.table


class Emetteur:
    """Envoie les alertes d'une règle, une seule fois chacune tant que le programme tourne.

    En mode update, une fenêtre ressort à chaque nouveau paiement, et les fenêtres se
    chevauchent : sans cette mémoire, une même alerte partirait à chaque lot. Elle est
    perdue à l'arrêt ; les doublons d'une relance sont éliminés par le MERGE de Bronze.
    """

    def __init__(self, producteur):
        self.producteur = producteur
        self.connues = {}  # tx_id, du plus ancien au plus récent

    def envoyer(self, lignes):
        nouvelles = {}
        for l in lignes:  # la même transaction sort de plusieurs fenêtres : garder le meilleur score
            if l.tx_id not in self.connues and (
                    l.tx_id not in nouvelles or l.score > nouvelles[l.tx_id].score):
                nouvelles[l.tx_id] = l
        erreurs = []
        for l in nouvelles.values():
            self.producteur.produce(
                ALERTES, key=l.carte_id, value=json.dumps(l.asDict()).encode(),
                on_delivery=lambda err, _: erreurs.append(err) if err else None)
        # Attendre Kafka avant de rendre la main : le lot n'est validé qu'une fois l'alerte reçue
        if nouvelles and (self.producteur.flush(35) or erreurs):
            raise RuntimeError(f"Alertes non confirmées par Kafka : {erreurs}")
        self.connues.update(dict.fromkeys(nouvelles))
        while len(self.connues) > MEMOIRE_ALERTES:
            del self.connues[next(iter(self.connues))]
        return len(nouvelles)


def traiter(regle, emetteur, appliquer):
    """Fonction de lot : un seul collect, car les alertes sont rares et l'état ne se calcule qu'une fois."""
    def lot_vers_kafka(lot, numero):
        nb = emetteur.envoyer(appliquer(lot).collect())
        if nb:
            print(f"{regle}, lot {numero} : {nb} alertes envoyées", flush=True)
    return lot_vers_kafka


def demarrer_cassandra(spark, session):
    """Lance l'écriture vers Cassandra, ou la reprend au lot interrompu."""
    cassandra.verifier_table(session)
    verifier_topic(TRANSACTIONS, cassandra.NOM)
    (
        cassandra.preparer(lire_topic(spark, TRANSACTIONS))
        .writeStream.queryName(cassandra.NOM)
        .foreachBatch(cassandra.ecrire_lot(session))
        .option("checkpointLocation", checkpoint(cassandra.NOM).as_uri())
        .trigger(processingTime="1 second")
        .start()
    )


def relancer_cassandra(spark, session):
    """Retourne True si l'écriture est repartie, False si Cassandra ne répond toujours pas."""
    try:
        demarrer_cassandra(spark, session)
    except cassandra.INJOIGNABLE:
        print("Cassandra ne répond pas. Les alertes continuent ; nouvel essai dans 5 s.", flush=True)
        return False
    print("Écriture vers Cassandra relancée : le lot interrompu est rejoué.", flush=True)
    return True


def main():
    # 8 tâches : l'écriture Cassandra en occupe au plus 2, les règles en gardent au moins 6
    spark = creer_session("paytanja-detection", memoire="1g", taches=6 + cassandra.TACHES)
    # En mode update, un lot sans donnée ne sert qu'à nettoyer l'état : le lot suivant le fera
    spark.conf.set("spark.sql.streaming.noDataMicroBatches.enabled", "false")
    verrou = verrouiller(spark, VERROU_DETECTION)  # à garder jusqu'à la fin
    if not spark.catalog.tableExists(moyenne_carte.TABLE) or moyenne_carte.derniere(spark).isEmpty():
        raise SystemExit("Moyennes absentes : lancer make moyenne d'abord.")

    session = cassandra.connecter_ou_quitter()
    cassandra.verifier_table(session)  # avant de lancer les règles

    moyennes = Moyennes()
    requetes = {
        "montant": (lambda tx: tx, lambda lot: regles.montant(lot, moyennes.lire(lot.sparkSession))),
        "rafale": (regles.rafale, lambda lot: lot),
    }
    for regle, (sur_le_flux, sur_le_lot) in requetes.items():
        nom = f"detection_{regle}"
        verifier_topic(TRANSACTIONS, nom)
        emetteur = Emetteur(Producer({"bootstrap.servers": BOOTSTRAP, **CONFIG}))
        (
            sur_le_flux(regles.valider(lire_topic(spark, TRANSACTIONS)))
            .writeStream.queryName(nom)
            .outputMode("update")
            .foreachBatch(traiter(regle, emetteur, sur_le_lot))
            .option("checkpointLocation", checkpoint(nom).as_uri())
            .trigger(processingTime="1 second")
            .start()
        )
    demarrer_cassandra(spark, session)
    print("Détection démarrée, un lot par seconde. Ctrl+C pour arrêter.", flush=True)
    attendre_arret(spark, essentielles=[f"detection_{r}" for r in requetes],
                   relancer=lambda: relancer_cassandra(spark, session), battre=activite.enregistreur())
    del verrou


if __name__ == "__main__":
    main()
