"""Arrêt brutal de l'écriture vers Cassandra, avec les vrais conteneurs (make test-reprise-cassandra).

Pendant un envoi, tue deux fois Python et la JVM avec kill -9, à chaque fois sur un lot
commencé et non validé ; la seconde fois, dès que ses premières lignes sont dans Cassandra.
Compare ensuite les 20 dernières transactions de chacune des 500 cartes avec Kafka, relu
par un client Python, sans Spark. Arrêter la détection et le générateur avant.
"""
import json
import time
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal

from cassandra.concurrent import execute_concurrent_with_args

from generateur.simulation import creer_cartes
from streaming import cassandra
from streaming.carte import LECTURE, NB
from streaming.kafka import TRANSACTIONS, checkpoint
from streaming.regles import AVANCE_MAX_S
from streaming.verifier import lire_kafka, tx_id_valide
from tests import outils_reprise as outils

DUREE_ENVOI = 60
NOM = cassandra.NOM


def en_cours():
    """Numéro du lot commencé et non validé, ou None."""
    return max(outils.numeros(NOM, "offsets") - outils.numeros(NOM, "commits"), default=None)


def positions(lot):
    """{partition: offset de fin} du lot, d'après le checkpoint."""
    fichier = checkpoint(NOM) / "offsets" / str(lot)
    return {int(p): o for p, o in json.loads(fichier.read_text().splitlines()[-1])[TRANSACTIONS].items()}


def lire_paiements():
    """{tx_id: (carte, ts en ms, montant, commerçant, ville, partition, offset)} depuis Kafka."""
    paiements = {}
    for m in lire_kafka(TRANSACTIONS):
        if tx_id_valide(m.value()):
            tx = json.loads(m.value())
            ts = round(datetime.fromisoformat(tx["ts"]).timestamp() * 1000)
            if ts <= m.timestamp()[1] + AVANCE_MAX_S * 1000:
                paiements[tx["tx_id"]] = (tx["carte_id"], ts, Decimal(str(tx["montant"])),
                                          tx["commercant_id"], tx["ville"], m.partition(), m.offset())
    return paiements


def lignes_ecrites(session, lot):
    """(lignes du lot déjà dans Cassandra, lignes du lot) : montre où l'arrêt a eu lieu."""
    debut, fin = positions(lot - 1), positions(lot)
    cles = [(c, ts, tx_id) for tx_id, (c, ts, *_, p, o) in lire_paiements().items()
            if debut[p] <= o < fin[p]]
    requete = session.prepare(
        f"SELECT tx_id FROM {cassandra.TABLE} WHERE carte_id = ? AND ts = ? AND tx_id = ?")
    resultats = execute_concurrent_with_args(session, requete, cles)
    return sum(r.result_or_exc.one() is not None for r in resultats), len(cles)


def tuer_pendant_un_lot(processus):
    outils.attendre_nouveau_lot(NOM, processus)
    jvm = outils.jvm_de(processus)
    while True:
        lot = outils.attendre(en_cours, processus)
        time.sleep(0.05)  # entrer dans le traitement du lot
        if en_cours() == lot:
            outils.tuer(processus, jvm)
            if en_cours() == lot:
                return lot


def tuer_a_la_premiere_ecriture(processus, session, depuis):
    """Tue dès qu'un paiement fait après le premier arrêt apparaît dans Cassandra.

    Le premier lot rejoue celui qui a été interrompu ; le suivant contient tous les paiements
    faits pendant le redémarrage de Spark : gros, donc plus long à écrire.
    """
    outils.attendre_nouveau_lot(NOM, processus)
    jvm = outils.jvm_de(processus)
    # tête de chaque partition : au plus une ligne par carte, lue en quelques millisecondes
    requete = session.prepare(f"SELECT ts FROM {cassandra.TABLE} PER PARTITION LIMIT 1")
    limite = datetime.fromtimestamp(depuis, timezone.utc).replace(tzinfo=None)  # le pilote rend de l'UTC sans fuseau
    outils.attendre(lambda: any(l.ts > limite for l in session.execute(requete)), processus)
    outils.tuer(processus, jvm)
    return en_cours()


def comparer(session):
    """Compare les 20 dernières de chaque carte, toutes colonnes comprises."""
    par_carte = defaultdict(list)
    for tx_id, (carte, ts, montant, commercant, ville, *_) in lire_paiements().items():
        par_carte[carte].append((ts, tx_id, montant, commercant, ville))
    cartes = [c.carte_id for c in creer_cartes()]
    resultats = execute_concurrent_with_args(
        session, session.prepare(LECTURE), [(c,) for c in cartes], raise_on_first_error=True)
    differentes, lignes = [], 0
    for carte, (_, resultat) in zip(cartes, resultats):
        lues = [(round((l.ts - datetime(1970, 1, 1)).total_seconds() * 1000), l.tx_id, l.montant,
                 l.commercant_id, l.ville) for l in resultat]
        attendues = sorted(par_carte[carte], key=lambda t: (-t[0], t[1]))[:NB]
        lignes += len(lues)
        if lues != attendues:
            differentes.append(carte)
    print(f"Kafka : paiements distincts      {sum(map(len, par_carte.values())):>7}")
    print(f"Cartes comparées                 {len(cartes):>7}")
    print(f"Lignes lues dans Cassandra       {lignes:>7}")
    print(f"Cartes différentes de Kafka      {len(differentes):>7}  {differentes[:5] or ''}")
    return lignes > 0 and not differentes


def main():
    session = cassandra.connecter_ou_quitter()
    detection, envoi = outils.lancer("streaming.detection"), None
    try:
        envoi = outils.lancer("generateur.producteur", "--duree", str(DUREE_ENVOI))
        lot = tuer_pendant_un_lot(detection)
        arret = time.time()
        ecrites, total = lignes_ecrites(session, lot)
        print(f"*** kill -9 pendant le lot {lot}, non validé : {ecrites} lignes écrites sur {total}", flush=True)

        detection = outils.lancer("streaming.detection")
        lot = tuer_a_la_premiere_ecriture(detection, session, arret + 2)
        assert envoi.poll() is None, "l'arrêt doit avoir lieu pendant l'envoi"
        if lot is None:
            raise SystemExit("Le lot s'est terminé avant l'arrêt : relancer le test.")
        ecrites, total = lignes_ecrites(session, lot)
        print(f"*** kill -9 pendant le lot {lot}, non validé : {ecrites} lignes écrites sur {total}", flush=True)

        detection = outils.lancer("streaming.detection")
        assert envoi.wait() == 0
        outils.attendre_a_jour(NOM, TRANSACTIONS, detection)
    finally:
        outils.arreter(detection, envoi)
    reussi = comparer(session)
    session.cluster.shutdown()
    print("RÉUSSI" if reussi else "ÉCHEC")
    raise SystemExit(0 if reussi else 1)


if __name__ == "__main__":
    main()
