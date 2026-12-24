"""Couche Bronze : validation des messages et écriture sans doublon dans Iceberg.

Utilisé par le streaming (historique.py) et par l'amorçage : même contrôle, même MERGE.
"""
from pyspark.sql import functions as F

from streaming.session import CATALOGUE

TABLE = f"{CATALOGUE}.bronze.transactions"
REJETS = f"{CATALOGUE}.bronze.transactions_rejets"

SCHEMA = """tx_id STRING, carte_id STRING, commercant_id STRING, ville STRING,
    lat DOUBLE, lon DOUBLE, montant DECIMAL(12,2), ts TIMESTAMP, fraude_injectee STRING"""
KAFKA = "kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP"
OBLIGATOIRES = ("tx_id", "carte_id", "montant", "ts")


def creer_tables(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOGUE}.bronze")
    # Une partition par jour : le MERGE et les traitements quotidiens ne lisent que leurs jours
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} ({SCHEMA}, {KAFKA}) "
              "USING iceberg PARTITIONED BY (days(ts))")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {REJETS} (valeur STRING, {KAFKA}) USING iceberg")


def separer(messages):
    """Sépare valides et rejetés. Entrée : valeur (texte JSON) et colonnes kafka_*.

    from_json donne NULL pour un JSON illisible ou un champ du mauvais type :
    un message est rejeté s'il lui manque un champ obligatoire.
    """
    lus = messages.withColumn("tx", F.from_json("valeur", SCHEMA))
    valide = F.lit(True)
    for champ in OBLIGATOIRES:
        valide &= F.col(f"tx.{champ}").isNotNull()
    kafka = ["kafka_partition", "kafka_offset", "kafka_ts"]
    return lus.where(valide).select("tx.*", *kafka), lus.where(~valide).select("valeur", *kafka)


def filtre_jours(jours):
    """Condition sur les jours du lot, en constantes : Iceberg écarte les autres partitions."""
    return "(" + " OR ".join(
        f"(c.ts >= TIMESTAMP '{j} 00:00:00Z' AND c.ts < TIMESTAMP '{j} 00:00:00Z' + INTERVAL 1 DAY)"
        for j in sorted(jours)
    ) + ")"


def fusionner(transactions):
    """Insère les tx_id absents de Bronze. Rejouer le même lot n'ajoute rien.

    Le filtre par jour est sûr : un même tx_id a toujours le même ts, donc le même jour.
    """
    spark = transactions.sparkSession  # dans foreachBatch, la vue n'existe que dans cette session
    jours = [l.jour for l in transactions.select(F.to_date("ts").alias("jour")).distinct().collect()]
    if not jours:
        return
    # MERGE ne dédoublonne pas la source : deux copies dans un même lot seraient insérées
    transactions.dropDuplicates(["tx_id"]).createOrReplaceTempView("lot")
    spark.sql(f"""
        MERGE INTO {TABLE} c USING lot s
        ON c.tx_id = s.tx_id AND {filtre_jours(jours)}
        WHEN NOT MATCHED THEN INSERT *
    """)


def enregistrer_rejets(rejets):
    """Garde les messages écartés. MERGE sur la position Kafka : décompte juste après un rejeu."""
    rejets.createOrReplaceTempView("lot_rejets")
    rejets.sparkSession.sql(f"""
        MERGE INTO {REJETS} c USING lot_rejets s
        ON c.kafka_partition = s.kafka_partition AND c.kafka_offset = s.kafka_offset
        WHEN NOT MATCHED THEN INSERT *
    """)
