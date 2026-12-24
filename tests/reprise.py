"""Test de reprise avec les vrais conteneurs (make test-reprise, un peu plus d'une minute).

Pendant un envoi, tue deux fois Python et la JVM Spark avec kill -9 :
  1. au milieu d'un lot ;
  2. après le commit Iceberg, avant la validation du checkpoint. Le lot est alors
     rejoué alors que ses données sont déjà écrites : le cas qui crée des doublons.
Puis compare Bronze à Kafka. Des doublons et des JSON invalides sont aussi envoyés.
"""
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka import Producer

from generateur.producteur import BOOTSTRAP, CONFIG, TOPIC
from generateur.simulation import Simulateur
from streaming.historique import CHECKPOINT
from streaming.session import RACINE, WAREHOUSE, creer_session
from streaming.verifier import bornes, comparer, consommateur

DUREE_ENVOI = 45
VERSION_ICEBERG = WAREHOUSE / "bronze/transactions/metadata/version-hint.text"


def numeros(genre):
    return {int(f.name) for f in CHECKPOINT.glob(f"{genre}/[0-9]*") if f.name.isdigit()}


def lancer(module, *options):
    return subprocess.Popen([sys.executable, "-u", "-m", module, *options], cwd=RACINE)


def jvm_de(processus):
    return int(subprocess.check_output(["pgrep", "-P", str(processus.pid), "java"]))


def vivant(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except FileNotFoundError:
        return False


def attendre(condition, processus, limite=90):
    fin = time.time() + limite
    while not (resultat := condition()):
        if processus.poll() is not None:
            raise SystemExit("L'historique s'est arrêté : voir le message ci-dessus.")
        if time.time() > fin:
            raise SystemExit("Délai dépassé.")
        time.sleep(0.001)
    return resultat


def version():
    try:
        return VERSION_ICEBERG.read_text()
    except FileNotFoundError:
        return ""


def tuer(processus, apres_commit_iceberg):
    """Attend le bon instant, tue Python et la JVM, retourne le lot interrompu."""
    deja_vus = numeros("commits")
    attendre(lambda: len(numeros("commits") - deja_vus) >= 1, processus)  # laisser un lot aboutir
    jvm = jvm_de(processus)
    while True:
        avant = version()
        faits = numeros("commits")
        lot = attendre(lambda: numeros("offsets") - numeros("commits") - faits, processus)
        lot = max(lot)
        if apres_commit_iceberg:
            attendre(lambda: version() != avant or lot in numeros("commits"), processus)
        if lot in numeros("commits"):
            continue  # instant manqué : viser le lot suivant
        os.kill(jvm, signal.SIGKILL)
        os.kill(processus.pid, signal.SIGKILL)
        processus.wait()
        while vivant(jvm):
            time.sleep(0.01)
        if lot not in numeros("commits"):
            break
        raise SystemExit("Le lot s'est terminé avant l'arrêt : relancer le test.")
    moment = "données écrites dans Iceberg, checkpoint non validé" if version() != avant else "lot en cours"
    print(f"*** kill -9 Python {processus.pid} et JVM {jvm} pendant le lot {lot} ({moment})", flush=True)
    return lot, version() != avant


def a_jour():
    """Vrai quand le dernier lot validé couvre tout le topic."""
    faits = numeros("commits")
    if not faits:
        return False
    lus = json.loads((CHECKPOINT / "offsets" / str(max(faits))).read_text().splitlines()[-1])[TOPIC]
    client = consommateur()
    fins = {str(p): fin for p, (_, fin) in bornes(client).items()}
    client.close()
    time.sleep(0.5)
    return lus == fins


def envoyer_cas_difficiles(messages):
    p = Producer({"bootstrap.servers": BOOTSTRAP, **CONFIG})
    for cle, valeur in messages:
        p.produce(TOPIC, key=cle, value=valeur)
    if p.flush(35):
        raise SystemExit("Messages non confirmés par Kafka.")


def main():
    simulateur = Simulateur(time.time())
    copies = [(tx["carte_id"], json.dumps(tx)) for _, tx in (next(simulateur) for _ in range(20))]
    invalides = [("C0001", v) for v in ("pas du json", '{"tx_id": "coupé', "{}", '{"tx_id": null}', "")]

    historique = lancer("streaming.historique", "--intervalle", "5")
    envoi = None
    try:
        envoi = lancer("generateur.producteur", "--duree", str(DUREE_ENVOI))
        envoyer_cas_difficiles(copies + invalides)
        tuer(historique, apres_commit_iceberg=False)
        assert envoi.poll() is None, "l'arrêt doit avoir lieu pendant l'envoi"

        envoyer_cas_difficiles(copies)  # mêmes tx_id, dans un autre lot
        historique = lancer("streaming.historique", "--intervalle", "5")
        _, ecrit = tuer(historique, apres_commit_iceberg=True)
        assert ecrit and envoi.poll() is None

        historique = lancer("streaming.historique", "--intervalle", "5")
        while envoi.poll() is None:
            time.sleep(0.5)
        assert envoi.returncode == 0
        attendre(a_jour, historique)
        historique.send_signal(signal.SIGTERM)
        historique.wait(60)
    finally:
        for p in (historique, envoi):
            if p and p.poll() is None:
                p.terminate()

    spark = creer_session("paytanja-test-reprise")
    reussi = comparer(spark)
    spark.stop()
    raise SystemExit(0 if reussi else 1)


if __name__ == "__main__":
    main()
