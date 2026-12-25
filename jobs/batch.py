"""Les quatre étapes du DAG à la suite, dans une seule session Spark, sans Airflow.

Avec des dates : traite ces jours. Sans date : tous les jours passés de Bronze qui ne sont
pas encore dans Silver, donc les 3 jours d'amorçage au premier lancement.
"""
import argparse
from datetime import date, datetime, timezone

from jobs import controle_qualite, gold, moyenne_carte, silver
from jobs.commun import ouvrir
from streaming import bronze

ETAPES = (silver.construire, controle_qualite.valider, gold.construire, moyenne_carte.construire)


def traiter(spark, jour):
    for etape in ETAPES:  # le contrôle lève SystemExit : les étapes suivantes ne démarrent pas
        etape(spark, jour)


def jours_manquants(spark, aujourd_hui):
    silver.creer_table(spark)
    de_bronze = {l[0] for l in spark.table(bronze.TABLE).selectExpr("date(ts)").distinct().collect()}
    de_silver = {l[0] for l in spark.table(silver.TABLE).select("jour").distinct().collect()}
    return sorted(j for j in de_bronze - de_silver if j < aujourd_hui)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jours", nargs="*", type=date.fromisoformat, help="AAAA-MM-JJ")
    jours = parser.parse_args().jours
    aujourd_hui = datetime.now(timezone.utc).date()
    spark, verrou = ouvrir("batch")
    if not jours and not (jours := jours_manquants(spark, aujourd_hui)):
        print("Rien à faire : tous les jours passés de Bronze sont déjà dans Silver.")
    for jour in sorted(jours):
        if jour >= aujourd_hui:
            print(f"Attention : le {jour} n'est pas terminé, le résultat sera partiel.")
        traiter(spark, jour)
    spark.stop()
    del verrou


if __name__ == "__main__":
    main()
