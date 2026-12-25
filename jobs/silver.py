"""Bronze vers silver.transactions : un jour typé, sans copie, dans sa propre partition.

Les valeurs anormales sont gardées : c'est au contrôle qualité de les voir et de bloquer.
"""
from pyspark.sql import functions as F

from jobs.commun import executer
from streaming import bronze
from streaming.session import CATALOGUE

TABLE = f"{CATALOGUE}.silver.transactions"
CHAMPS = ["tx_id", "carte_id", "commercant_id", "ville", "lat", "lon", "montant", "ts",
          "fraude_injectee"]  # l'étiquette ne sert qu'à l'évaluation (étape 6)


def creer_table(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOGUE}.silver")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} ({bronze.SCHEMA}, jour DATE) "
              "USING iceberg PARTITIONED BY (jour)")


def construire(spark, jour):
    creer_table(spark)
    lignes = (
        spark.table(bronze.TABLE).alias("c").where(bronze.filtre_jours([jour]))
        .select(*CHAMPS)
        # Sur tous les champs, pas sur tx_id seul : deux lignes de même tx_id mais de contenu
        # différent sont une anomalie. En garder une au hasard la cacherait au contrôle.
        .dropDuplicates()
        .withColumn("jour", F.lit(jour))
    )
    # Filtre explicite : si le jour est devenu vide, sa partition est vidée.
    # overwritePartitions() ne remplace que les partitions présentes dans les nouvelles lignes.
    lignes.writeTo(TABLE).overwrite(F.col("jour") == F.lit(jour))
    nb = spark.table(TABLE).where(F.col("jour") == F.lit(jour)).count()
    print(f"silver {jour} : {nb} transactions", flush=True)


if __name__ == "__main__":
    executer("silver", construire)
