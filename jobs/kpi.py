"""Affiche les indicateurs d'un jour : make kpi DATE=2026-12-24. Lecture seule, sans verrou."""
import argparse
from datetime import date

from pyspark.sql import functions as F

from jobs import gold
from streaming.session import creer_session

COLONNES = ("nb_transactions", "montant_total", "nb_alertes_montant", "nb_alertes_rafale")


def afficher(lignes):
    print(f"{'ville':<12}{'transactions':>14}{'montant total':>18}{'al. montant':>13}{'al. rafale':>12}")
    totaux = [sum(l[c] for l in lignes) for c in COLONNES]
    for ville, valeurs in [(l.ville, [l[c] for c in COLONNES]) for l in lignes] + [("Total", totaux)]:
        print("{:<12}{:>14}{:>18}{:>13}{:>12}".format(ville, *valeurs))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jour", type=date.fromisoformat, help="AAAA-MM-JJ")
    jour = parser.parse_args().jour
    spark = creer_session("paytanja-kpi", memoire="1g", taches=2)
    lignes = []
    if spark.catalog.tableExists(gold.TABLE):
        lignes = spark.table(gold.TABLE).where(F.col("jour") == F.lit(jour)).orderBy("ville").collect()
    if not lignes:
        raise SystemExit(f"Aucun indicateur pour le {jour} : lancer make batch DATE={jour}.")
    print(f"\nIndicateurs du {jour}")
    afficher(lignes)
    spark.stop()


if __name__ == "__main__":
    main()
