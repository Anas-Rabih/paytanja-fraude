"""Efface ensemble tous les checkpoints (historique et détection), warehouse, Kafka et la table
Cassandra. Effacer l'un sans les autres ferait perdre des messages : le checkpoint
retient les offsets déjà lus."""
import fcntl
import shutil
import subprocess

from streaming import cassandra
from streaming.session import CHECKPOINTS, RACINE, VERROU_BATCH, VERROU_BRONZE, VERROU_DETECTION, WAREHOUSE


def ouvrir_cassandra():
    """Session vers Cassandra, ou None si le conteneur n'existe pas (après make down) : rien à vider."""
    conteneur = subprocess.run(["docker", "compose", "--profile", "cassandra", "ps", "--all", "--quiet",
                                "cassandra-1"], cwd=RACINE, check=True, capture_output=True, text=True)
    return cassandra.connecter_ou_quitter() if conteneur.stdout.strip() else None


def main():
    with (open(VERROU_BRONZE, "a") as bronze, open(VERROU_DETECTION, "a") as detection,
          open(VERROU_BATCH, "a") as batch):
        try:
            for f in (bronze, detection, batch):
                fcntl.lockf(f, fcntl.LOCK_EX | fcntl.LOCK_NB)  # même verrou que la JVM de Spark
        except OSError:
            raise SystemExit("L'historique, l'amorçage, la détection ou un traitement quotidien tourne : "
                             "l'arrêter avant le reset.")
        session = ouvrir_cassandra()  # avant tout effacement : injoignable, on ne touche à rien
        print(f"Seront effacés définitivement :\n  - {CHECKPOINTS}\n  - {WAREHOUSE}"
              "\n  - les 3 conteneurs Kafka et tous leurs messages"
              f"\n  - le contenu de la table Cassandra {cassandra.TABLE}")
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
        if session:
            if cassandra.identifiant(session):
                session.execute(f"TRUNCATE {cassandra.TABLE}", timeout=60)
            session.cluster.shutdown()
    print("Terminé. Relancer avec make up.")


if __name__ == "__main__":
    main()
