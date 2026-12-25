"""Montre le blocage : un jour valide est publié, puis trois paiements invalides arrivent.

Tout se passe dans un warehouse temporaire, effacé à la fin. Les vraies données ne sont pas lues.
"""
import json
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path

from generateur import amorcage
from jobs import batch, gold, moyenne_carte
from streaming import bronze
from streaming.session import creer_session

JOUR = date(2026, 12, 24)
INVALIDES = [{"montant": -50}, {"ville": "Paris"}, {"commercant_id": None}]


def ajouter(spark, champs, numero):
    """Passe par le même chemin que le streaming : Bronze accepte ces messages bien formés."""
    tx = {"tx_id": f"invalide-{numero}", "carte_id": "C0001", "commercant_id": "M001", "ville": "Fès",
          "lat": 34.0, "lon": -5.0, "montant": 120, "ts": f"{JOUR}T12:00:00Z", **champs}
    recu = datetime(2026, 12, 24, 12, tzinfo=timezone.utc)
    message = spark.createDataFrame([(json.dumps(tx), 0, numero, recu)], f"valeur STRING, {bronze.KAFKA}")
    bronze.fusionner(bronze.separer(message)[0])


def etat_gold(spark):
    """Contenu et numéro de snapshot : un snapshot identique prouve qu'aucune écriture n'a eu lieu."""
    return {t: (spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").first()[0],
                sorted(map(tuple, spark.table(t).collect())))
            for t in (gold.TABLE, moyenne_carte.TABLE)}


def main():
    with tempfile.TemporaryDirectory(prefix="paytanja-demo-") as dossier:
        spark = creer_session("paytanja-demo", Path(dossier), memoire="1g", taches=4)
        bronze.creer_tables(spark)
        amorcage.charger_jour(spark, JOUR, duree=60)

        print(f"\n1. Données valides (warehouse temporaire {dossier})")
        batch.traiter(spark, JOUR)
        avant = etat_gold(spark)

        print("\n2. Trois paiements invalides arrivent dans Bronze, puis le même jour est relancé")
        for numero, champs in enumerate(INVALIDES):
            ajouter(spark, champs, numero)
            print("  ", champs)
        try:
            batch.traiter(spark, JOUR)
            bloque = False
        except SystemExit as echec:
            print(echec)
            bloque = True

        intact = etat_gold(spark) == avant
        print(f"\n3. Blocage : {'oui' if bloque else 'NON'}. "
              f"Gold inchangé (contenu et snapshots) : {'oui' if intact else 'NON'}")
        spark.stop()
    print("RÉUSSI" if bloque and intact else "ÉCHEC")
    raise SystemExit(0 if bloque and intact else 1)


if __name__ == "__main__":
    main()
