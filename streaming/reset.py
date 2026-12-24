"""Efface ensemble tous les checkpoints (historique et détection), warehouse et Kafka. Effacer l'un sans les autres
ferait perdre des messages : le checkpoint retient les offsets déjà lus."""
import fcntl
import shutil
import subprocess

from streaming.session import CHECKPOINTS, RACINE, VERROU_BRONZE, VERROU_DETECTION, WAREHOUSE


def main():
    with open(VERROU_BRONZE, "a") as bronze, open(VERROU_DETECTION, "a") as detection:
        try:
            for f in (bronze, detection):
                fcntl.lockf(f, fcntl.LOCK_EX | fcntl.LOCK_NB)  # même verrou que la JVM de Spark
        except OSError:
            raise SystemExit("L'historique, l'amorçage ou la détection tourne : l'arrêter avant le reset.")
        print(f"Seront effacés définitivement :\n  - {CHECKPOINTS}\n  - {WAREHOUSE}"
              "\n  - les 3 conteneurs Kafka et tous leurs messages")
        try:
            reponse = input("Taper « oui » pour confirmer : ")
        except EOFError:
            reponse = ""
        if reponse.strip().lower() != "oui":
            raise SystemExit("Annulé, rien n'a été effacé.")
        # Checkpoint d'abord : interrompu ici, tout serait relu depuis Kafka, sans perte
        for dossier in (CHECKPOINTS, WAREHOUSE):
            if dossier.exists():
                shutil.rmtree(dossier)
        subprocess.run(["docker", "compose", "--profile", "kafka", "rm", "--stop", "--force", "--volumes",
                        "kafka-1", "kafka-2", "kafka-3"], cwd=RACINE, check=True)
    print("Terminé. Relancer avec make up.")


if __name__ == "__main__":
    main()
