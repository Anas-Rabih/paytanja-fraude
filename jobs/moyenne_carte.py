"""Moyenne de dépense par carte, de Bronze vers gold.moyenne_carte.

Les montants supérieurs à 10 fois la médiane de la carte sont exclus : l'amorçage contient
des fraudes sans alerte, et la médiane, elle, ne bouge presque pas avec quelques gros montants.
L'étiquette fraude_injectee n'est jamais lue. Airflow réutilisera ce programme (étape 5).
"""
from pyspark.sql import functions as F

from streaming import bronze
from streaming.session import CATALOGUE, creer_session

TABLE = f"{CATALOGUE}.gold.moyenne_carte"
FACTEUR_EXCLUSION = 10


def calculer(transactions):
    """Une ligne par carte : moyenne et médiane, nombre de paiements gardés et exclus."""
    montants = transactions.select("carte_id", "montant")
    medianes = montants.groupBy("carte_id").agg(F.median("montant").alias("mediane"))
    garde = F.col("montant") <= FACTEUR_EXCLUSION * F.col("mediane")
    return (
        montants.join(medianes, "carte_id").groupBy("carte_id")
        .agg(
            F.avg(F.when(garde, F.col("montant"))).cast("decimal(16,6)").alias("moyenne"),
            F.first("mediane").alias("mediane"),
            F.count_if(garde).alias("nb_gardes"),
            F.count_if(~garde).alias("nb_exclus"),
        )
    )


def ecrire(spark, moyennes):
    """Remplace tout le contenu en un seul commit : la détection voit l'ancien ou le nouveau."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOGUE}.gold")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} (carte_id STRING, moyenne DECIMAL(16,6), "
              "mediane DOUBLE, nb_gardes BIGINT, nb_exclus BIGINT) USING iceberg")
    moyennes.writeTo(TABLE).overwrite(F.lit(True))


def main():
    spark = creer_session("paytanja-moyenne", memoire="1g")
    if not spark.catalog.tableExists(bronze.TABLE) or spark.table(bronze.TABLE).isEmpty():
        raise SystemExit("Bronze est vide : lancer make amorcer d'abord.")
    ecrire(spark, calculer(spark.table(bronze.TABLE)))
    bilan = spark.table(TABLE).selectExpr("count(*)", "sum(nb_gardes)", "sum(nb_exclus)").first()
    print("{} cartes, {} paiements gardés, {} exclus".format(*bilan))
    spark.stop()


if __name__ == "__main__":
    main()
