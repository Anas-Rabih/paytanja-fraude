"""Test de reprise avec les vrais conteneurs (make test-reprise, un peu plus d'une minute).

Pendant un envoi, tue deux fois Python et la JVM Spark avec kill -9 :
  1. au milieu d'un lot ;
  2. après le commit Iceberg, avant la validation du checkpoint. Le lot est alors
     rejoué alors que ses données sont déjà écrites : le cas qui crée des doublons.
Puis compare Bronze à Kafka. Arrêter la détection avant. Des doublons et des JSON invalides sont aussi envoyés.
"""
import json
import time

from confluent_kafka import Producer

from generateur.producteur import BOOTSTRAP, CONFIG
from generateur.simulation import Simulateur
from streaming.kafka import ALERTES, TRANSACTIONS
from streaming.session import WAREHOUSE, creer_session
from streaming.verifier import comparer
from tests import outils_reprise as outils

DUREE_ENVOI = 45
NOM = "historique"
VERSION_ICEBERG = WAREHOUSE / "bronze/transactions/metadata/version-hint.text"


def version():
    try:
        return VERSION_ICEBERG.read_text()
    except FileNotFoundError:
        return ""


def tuer_pendant_un_lot(processus, apres_commit_iceberg):
    """Attend le bon instant, puis tue Python et la JVM."""
    outils.attendre_nouveau_lot(NOM, processus)  # laisser un lot aboutir
    jvm = outils.jvm_de(processus)
    while True:
        avant = version()
        faits = outils.numeros(NOM, "commits")
        lot = max(outils.attendre(
            lambda: outils.numeros(NOM, "offsets") - outils.numeros(NOM, "commits") - faits, processus))
        if apres_commit_iceberg:
            outils.attendre(
                lambda: version() != avant or lot in outils.numeros(NOM, "commits"), processus)
        if lot in outils.numeros(NOM, "commits"):
            continue  # instant manqué : viser le lot suivant
        outils.tuer(processus, jvm)
        break
    if lot in outils.numeros(NOM, "commits"):
        raise SystemExit("Le lot s'est terminé avant l'arrêt : relancer le test.")
    ecrit = version() != avant
    moment = "données écrites dans Iceberg, checkpoint non validé" if ecrit else "lot en cours"
    print(f"*** kill -9 Python {processus.pid} et JVM {jvm} pendant le lot {lot} ({moment})", flush=True)
    return ecrit


def envoyer_cas_difficiles(messages):
    p = Producer({"bootstrap.servers": BOOTSTRAP, **CONFIG})
    for cle, valeur in messages:
        p.produce(TRANSACTIONS, key=cle, value=valeur)
    if p.flush(35):
        raise SystemExit("Messages non confirmés par Kafka.")


def main():
    simulateur = Simulateur(time.time())
    copies = [(tx["carte_id"], json.dumps(tx)) for _, tx in (next(simulateur) for _ in range(20))]
    invalides = [("C0001", v) for v in ("pas du json", '{"tx_id": "coupé', "{}", '{"tx_id": null}', "")]

    historique = outils.lancer("streaming.historique", "--intervalle", "5")
    envoi = None
    try:
        envoi = outils.lancer("generateur.producteur", "--duree", str(DUREE_ENVOI))
        envoyer_cas_difficiles(copies + invalides)
        tuer_pendant_un_lot(historique, apres_commit_iceberg=False)
        assert envoi.poll() is None, "l'arrêt doit avoir lieu pendant l'envoi"

        envoyer_cas_difficiles(copies)  # mêmes tx_id, dans un autre lot
        historique = outils.lancer("streaming.historique", "--intervalle", "5")
        assert tuer_pendant_un_lot(historique, apres_commit_iceberg=True) and envoi.poll() is None

        historique = outils.lancer("streaming.historique", "--intervalle", "5")
        while envoi.poll() is None:
            time.sleep(0.5)
        assert envoi.returncode == 0
        outils.attendre_a_jour(NOM, TRANSACTIONS, historique)
        outils.attendre_a_jour("historique_alertes", ALERTES, historique)
    finally:
        outils.arreter(historique, envoi)

    spark = creer_session("paytanja-test-reprise")
    reussi = comparer(spark)
    spark.stop()
    raise SystemExit(0 if reussi else 1)


if __name__ == "__main__":
    main()
