"""Périodes pendant lesquelles la détection a tourné, pour l'évaluation (jobs/evaluation.py).

Spark ne garde que ses 100 derniers lots dans le checkpoint : on ne peut pas y relire ces
périodes. Un fichier par lancement, nommé par l'heure de début, contient la dernière heure où
la détection était en marche. Il est réécrit chaque seconde : après un kill -9, il reste juste
à une seconde près. Rangé avec les checkpoints, il est effacé par make reset.
"""
import os
import time
from datetime import datetime, timezone

from streaming.session import CHECKPOINTS

DOSSIER = CHECKPOINTS / "detection_activite"


def enregistreur(dossier=DOSSIER):
    """Commence une période. Retourne la fonction à appeler régulièrement pour la prolonger."""
    dossier.mkdir(parents=True, exist_ok=True)
    fichier = dossier / f"{time.time():.3f}.txt"

    def battre():
        provisoire = fichier.with_suffix(".tmp")
        provisoire.write_text(f"{time.time():.3f}")
        os.replace(provisoire, fichier)  # atomique : jamais de fichier à moitié écrit

    battre()
    return battre


def periodes(dossier=DOSSIER):
    """[(début, fin)] en UTC, dans l'ordre."""
    def heure(texte):
        return datetime.fromtimestamp(float(texte), timezone.utc)
    return sorted((heure(f.stem), heure(f.read_text())) for f in dossier.glob("*.txt"))
