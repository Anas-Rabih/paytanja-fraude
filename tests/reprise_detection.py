"""Arrêt brutal de la détection avec les vrais conteneurs (make test-reprise-detection).

Pendant un envoi riche en fraudes, tue deux fois Python et la JVM avec kill -9 :
  1. au milieu d'un lot de la règle rafale ;
  2. dès qu'une alerte arrive dans Kafka, donc le plus souvent avant la validation du lot.
Recalcule ensuite les alertes attendues en Python, sans Spark, à partir de Kafka.
Aucune ne doit manquer ni être en trop ; un renvoi après relance est toléré.
Arrêter la détection avant, et ne pas relancer make moyenne pendant le test.
"""
import json
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime

from confluent_kafka import Producer, TopicPartition

from generateur import simulation
from generateur.producteur import BOOTSTRAP, CONFIG, envoyer
from jobs.moyenne_carte import TABLE as TABLE_MOYENNES
from streaming.kafka import ALERTES, TRANSACTIONS, bornes, consommateur
from streaming.regles import AVANCE_MAX_S
from streaming.session import creer_session
from streaming.verifier import lire_kafka, tx_id_valide
from tests import outils_reprise as outils

DUREE_ENVOI = 50
NOM = "detection_rafale"


def tuer_pendant_un_lot(processus):
    outils.attendre_nouveau_lot(NOM, processus)
    jvm = outils.jvm_de(processus)
    while True:
        outils.attendre(lambda: outils.numeros(NOM, "offsets") - outils.numeros(NOM, "commits"), processus)
        time.sleep(0.05)  # entrer dans le calcul du lot
        if outils.numeros(NOM, "offsets") - outils.numeros(NOM, "commits"):
            outils.tuer(processus, jvm)
            return "pendant un lot"


def tuer_a_la_premiere_alerte(processus):
    outils.attendre_nouveau_lot(NOM, processus)
    jvm = outils.jvm_de(processus)
    client = consommateur()
    client.assign([TopicPartition(ALERTES, p, fin) for p, (_, fin) in bornes(client, ALERTES).items()])

    def rafale_recue():
        m = client.poll(0.01)
        return m and not m.error() and json.loads(m.value())["regle"] == "rafale"
    outils.attendre(rafale_recue, processus)
    outils.tuer(processus, jvm)
    client.close()
    valide = not outils.numeros(NOM, "offsets") - outils.numeros(NOM, "commits")
    return f"à la réception d'une alerte, lot {'déjà' if valide else 'non'} validé"


def alertes_attendues(moyennes, depuis):
    """Les deux règles réécrites en Python, pour les paiements faits depuis le début du test."""
    paiements = {}
    for m in lire_kafka(TRANSACTIONS):
        if tx_id_valide(m.value()):
            tx = json.loads(m.value())
            t = datetime.fromisoformat(tx["ts"]).timestamp()
            if t <= m.timestamp()[1] / 1000 + AVANCE_MAX_S:
                paiements[tx["tx_id"]] = (t, tx["carte_id"], tx["montant"])
    attendues, fenetres = set(), defaultdict(list)
    for tx_id, (t, carte, montant) in paiements.items():
        if carte in moyennes and montant > 10 * moyennes[carte] and t >= depuis:
            attendues.add((tx_id, "montant"))
        for k in range(6):  # les 6 fenêtres glissantes qui contiennent t
            fenetres[carte, int(t // 10) - k].append((t, tx_id))
    for contenu in fenetres.values():
        attendues |= {(tx_id, "rafale") for t, tx_id in sorted(contenu)[5:] if t >= depuis}
    return attendues


def main():
    simulation.P_FRAUDE_MONTANT = 0.03  # beaucoup de fraudes, pour en avoir autour des arrêts
    simulation.INTERVALLE_RAFALE_S = 3
    bilan = {}

    def envoi_fraudes():
        producteur = Producer({"bootstrap.servers": BOOTSTRAP, **CONFIG})
        bilan.update(envoyer(producteur, simulation.Simulateur(time.time()), DUREE_ENVOI))

    debut = time.time()
    envoi = threading.Thread(target=envoi_fraudes, daemon=True)
    detection = outils.lancer("streaming.detection")
    try:
        envoi.start()
        for tuer in (tuer_pendant_un_lot, tuer_a_la_premiere_alerte):
            moment = tuer(detection)
            assert envoi.is_alive(), "l'arrêt doit avoir lieu pendant l'envoi"
            print(f"*** kill -9 de Python et de la JVM {moment}", flush=True)
            detection = outils.lancer("streaming.detection")
        envoi.join()
        assert bilan["erreur"] == 0
        for nom in ("detection_montant", NOM):
            outils.attendre_a_jour(nom, TRANSACTIONS, detection)
    finally:
        outils.arreter(detection)

    spark = creer_session("paytanja-test-reprise-detection", memoire="1g")
    moyennes = {l.carte_id: float(l.moyenne) for l in spark.table(TABLE_MOYENNES).collect()}
    spark.stop()
    attendues = alertes_attendues(moyennes, debut)
    recues = Counter()
    for m in lire_kafka(ALERTES):
        a = json.loads(m.value())
        if datetime.fromisoformat(a["ts"]).timestamp() >= debut:
            recues[a["tx_id"], a["regle"]] += 1

    par_regle = Counter(regle for _, regle in attendues)
    manquantes, en_trop = attendues - set(recues), set(recues) - attendues
    print(f"Paiements envoyés               {bilan['ok']:>6}")
    print(f"Alertes attendues               {len(attendues):>6}  {dict(par_regle)}")
    print(f"Alertes distinctes reçues       {len(recues):>6}")
    print(f"Alertes manquantes              {len(manquantes):>6}")
    print(f"Alertes en trop                 {len(en_trop):>6}")
    print(f"Renvois après relance (tolérés) {sum(recues.values()) - len(recues):>6}")
    reussi = bool(attendues) and not manquantes and not en_trop
    print("RÉUSSI" if reussi else "ÉCHEC")
    raise SystemExit(0 if reussi else 1)


if __name__ == "__main__":
    main()
