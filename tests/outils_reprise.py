"""Outils communs aux deux tests d'arrêt brutal."""
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from streaming.kafka import checkpoint, retard
from streaming.session import RACINE


def lancer(module, *options):
    return subprocess.Popen([sys.executable, "-u", "-m", module, *options], cwd=RACINE)


def numeros(nom, genre):
    """Lots présents dans le checkpoint : « offsets » = commencés, « commits » = validés."""
    return {int(f.name) for f in checkpoint(nom).glob(f"{genre}/[0-9]*") if f.name.isdigit()}


def attendre(condition, processus, limite=90):
    fin = time.time() + limite
    while not (resultat := condition()):
        if processus.poll() is not None:
            raise SystemExit("Le programme testé s'est arrêté : voir le message ci-dessus.")
        if time.time() > fin:
            raise SystemExit("Délai dépassé.")
        time.sleep(0.001)
    return resultat


def attendre_nouveau_lot(nom, processus):
    deja_vus = numeros(nom, "commits")
    attendre(lambda: numeros(nom, "commits") - deja_vus, processus)


def jvm_de(processus):
    return int(subprocess.check_output(["pgrep", "-P", str(processus.pid), "java"]))


def vivant(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except FileNotFoundError:
        return False


def tuer(processus, jvm):
    """kill -9 de la JVM Spark et de Python, puis attente de leur disparition."""
    os.kill(jvm, signal.SIGKILL)
    os.kill(processus.pid, signal.SIGKILL)
    processus.wait()
    while vivant(jvm):
        time.sleep(0.01)


def attendre_a_jour(nom, topic, processus):
    def a_jour():
        time.sleep(0.5)
        return retard(nom, topic) == 0
    attendre(a_jour, processus)


def arreter(*processus):
    for p in processus:
        if p and p.poll() is None:
            p.terminate()
            p.wait(60)
