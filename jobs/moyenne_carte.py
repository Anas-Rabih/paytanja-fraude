"""Moyenne de dépense par carte, de Silver vers gold.moyenne_carte, sur les 7 derniers jours.

Deux exclusions, sans jamais lire l'étiquette fraude_injectee :
- les transactions en alerte ;
- les montants supérieurs à 10 fois la médiane de la carte, car l'amorçage contient des
  fraudes sans alerte. La médiane, elle, ne bouge presque pas avec quelques gros montants.
"""
from datetime import timedelta

from pyspark.sql import functions as F

from jobs import controle_qualite, silver
from jobs.commun import executer
from streaming import bronze
from streaming.session import CATALOGUE

TABLE = f"{CATALOGUE}.gold.moyenne_carte"
FACTEUR_EXCLUSION = 10
NB_JOURS = 7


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


def ecrire(spark, moyennes, jour):
    """Remplace le jour en un seul commit : la détection voit l'ancien contenu ou le nouveau."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOGUE}.gold")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} (carte_id STRING, moyenne DECIMAL(16,6), "
              "mediane DOUBLE, nb_gardes BIGINT, nb_exclus BIGINT, jour DATE) "
              "USING iceberg PARTITIONED BY (jour)")
    if "jour" not in spark.table(TABLE).columns:  # table de l'étape 3, sans partition
        spark.sql(f"ALTER TABLE {TABLE} ADD COLUMN jour DATE")
        spark.sql(f"ALTER TABLE {TABLE} ADD PARTITION FIELD jour")
    ancienne = not spark.table(TABLE).where("jour IS NULL").isEmpty()
    filtre = F.lit(True) if ancienne else F.col("jour") == F.lit(jour)
    moyennes.withColumn("jour", F.lit(jour)).writeTo(TABLE).overwrite(filtre)


def derniere(spark, avant=None):
    """Moyennes du jour le plus récent, pour la détection. Relancer un ancien jour ne les change pas.

    avant : ne regarder que les jours précédents, pour retrouver les moyennes utilisées ce jour-là.
    """
    table = spark.table(TABLE)
    if "jour" not in table.columns:  # table de l'étape 3, avant le premier traitement quotidien
        return table
    if avant is not None:
        table = table.where(F.col("jour") < F.lit(avant))
    return table.where(F.col("jour") == F.lit(table.agg(F.max("jour")).first()[0]))


def construire(spark, jour):
    controle_qualite.exiger(spark, jour)
    fenetre = [jour - timedelta(days=n) for n in range(NB_JOURS)]
    # Silver garde aussi les jours refusés par le contrôle : ils ne doivent pas entrer ici
    mesures = controle_qualite.mesurer(spark, fenetre)
    valides = [j for j in sorted(fenetre) if controle_qualite.est_valide(mesures[j])]
    refuses = [j for j in sorted(fenetre) if mesures[j]["volume"] and j not in valides]

    transactions = spark.table(silver.TABLE).where(F.col("jour").isin(valides))
    alertes = spark.table(bronze.ALERTES).alias("c").where(bronze.filtre_jours(valides))
    ecrire(spark, calculer(transactions.join(alertes, "tx_id", "left_anti")), jour)

    cartes, gardes, exclus = spark.table(TABLE).where(F.col("jour") == F.lit(jour)).selectExpr(
        "count(*)", "sum(nb_gardes)", "sum(nb_exclus)").first()
    en_alerte = sum(mesures[j]["volume"] for j in valides) - gardes - exclus
    print(f"moyenne {jour} : {cartes} cartes, {gardes} paiements gardés, {en_alerte} exclus car en "
          f"alerte, {exclus} exclus car > {FACTEUR_EXCLUSION} fois la médiane")
    print(f"  jours utilisés : {', '.join(map(str, valides))}", flush=True)
    if refuses:
        print(f"  jours ignorés, refusés par le contrôle : {', '.join(map(str, refuses))}", flush=True)


if __name__ == "__main__":
    executer("moyenne", construire)
