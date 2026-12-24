"""Efface ensemble checkpoint, warehouse et Kafka. Effacer l'un sans les autres
ferait perdre des messages : le checkpoint retient les offsets déjà lus."""
import fcntl
import shutil
import subprocess

from streaming.session import CHECKPOINTS, RACINE, VERROU, WAREHOUSE


def main():
    with open(VERROU, "a") as f:
        try:
            fcntl.lockf(f, fcntl.LOCK_EX | fcntl.LOCK_NB)  # même verrou que la JVM de Spark
        except OSError:
            raise SystemExit("Un programme écrit dans Bronze : l'arrêter avant le reset.")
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
