"""Silver vers gold.kpi_quotidien : une ligne par jour et par ville."""
from pyspark.sql import functions as F

from jobs import controle_qualite, silver
from jobs.commun import executer
from streaming import bronze
from streaming.session import CATALOGUE

TABLE = f"{CATALOGUE}.gold.kpi_quotidien"


def alertes_du_jour(spark, jour):
    """Bronze suffit : le MERGE y garantit une ligne par (tx_id, regle), déjà typée.
    Le ts d'une alerte est celui du paiement : les deux sont donc dans le même jour."""
    return spark.table(bronze.ALERTES).alias("c").where(bronze.filtre_jours([jour]))


def calculer(transactions, alertes):
    """L'alerte n'a pas de ville : on la retrouve par tx_id.

    Les alertes sont d'abord ramenées à une ligne par transaction. Sans cela, une transaction
    signalée par les deux règles sortirait deux fois de la jointure, avec son montant.
    """
    par_transaction = alertes.groupBy("tx_id").agg(
        F.max((F.col("regle") == "montant").cast("int")).alias("montant_anormal"),
        F.max((F.col("regle") == "rafale").cast("int")).alias("rafale"),
    )
    return (
        transactions.join(par_transaction, "tx_id", "left")
        .groupBy("jour", "ville")
        .agg(
            F.count("*").alias("nb_transactions"),
            F.sum("montant").cast("decimal(22,2)").alias("montant_total"),
            F.coalesce(F.sum("montant_anormal"), F.lit(0)).alias("nb_alertes_montant"),
            F.coalesce(F.sum("rafale"), F.lit(0)).alias("nb_alertes_rafale"),
        )
    )


def construire(spark, jour):
    controle_qualite.exiger(spark, jour)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOGUE}.gold")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} (jour DATE, ville STRING, nb_transactions BIGINT, "
              "montant_total DECIMAL(22,2), nb_alertes_montant BIGINT, nb_alertes_rafale BIGINT) "
              "USING iceberg PARTITIONED BY (jour)")
    du_jour = F.col("jour") == F.lit(jour)
    alertes = alertes_du_jour(spark, jour)
    calculer(spark.table(silver.TABLE).where(du_jour), alertes).writeTo(TABLE).overwrite(du_jour)

    villes, comptees = spark.table(TABLE).where(du_jour).selectExpr(
        "count(*)", "sum(nb_alertes_montant + nb_alertes_rafale)").first()
    print(f"gold {jour} : {villes} villes, {comptees} alertes comptées", flush=True)
    if orphelines := alertes.count() - comptees:
        print(f"Attention : {orphelines} alertes sans transaction dans Silver", flush=True)


if __name__ == "__main__":
    executer("gold", construire)
