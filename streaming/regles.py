"""Les deux règles de détection, en fonctions pures (DataFrame vers DataFrame)."""
from pyspark.sql import functions as F

# Seulement les champs utiles aux règles : l'étiquette d'évaluation n'est jamais lue
SCHEMA = "tx_id STRING, carte_id STRING, montant DECIMAL(12,2), ts TIMESTAMP"
CHAMPS = ("tx_id", "carte_id", "montant", "ts")

# L'avance tolérée reste sous le délai du watermark : watermark <= heure Kafka + 60 s - 120 s,
# donc il ne dépasse jamais l'heure réelle et aucun paiement à l'heure n'est perdu
AVANCE_MAX_S = 60
WATERMARK_S = 120
FACTEUR_MONTANT = 10
SEUIL_RAFALE = 6  # « plus de 5 »


def valider(messages, schema=SCHEMA):
    """Écarte les JSON invalides et les ts trop loin dans le futur.

    À appliquer avant le watermark : il suit le plus grand ts vu, donc un seul ts futur
    ferait rejeter tous les paiements suivants. On compare à l'heure de réception par Kafka
    et non à l'horloge, pour que le rejeu d'un lot donne le même résultat.
    """
    lus = messages.select(F.from_json("valeur", schema).alias("tx"), "kafka_ts")
    valide = F.col("tx.ts") <= F.col("kafka_ts") + F.expr(f"INTERVAL {AVANCE_MAX_S} SECONDS")
    for champ in CHAMPS:
        valide &= F.col(f"tx.{champ}").isNotNull()
    return lus.where(valide).select("tx.*")


def score(valeur, seuil):
    """0,5 au seuil, puis tend vers 1 quand la valeur s'en éloigne."""
    return F.round(1 - seuil.cast("double") / (2 * valeur.cast("double")), 3)


def alerte(regle, note):
    ts = F.date_format("ts", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("ts")  # session en UTC
    return ["tx_id", "carte_id", F.lit(regle).alias("regle"), note.alias("score"), ts]


def montant(transactions, moyennes, facteur=FACTEUR_MONTANT):
    """Montant anormal : plus de 10 fois la moyenne de la carte. Sans état.

    La détection garde toujours le facteur par défaut ; seule l'évaluation en essaie d'autres.
    """
    seuil = facteur * F.col("moyenne")
    return (
        transactions.join(F.broadcast(moyennes), "carte_id")
        .where(F.col("montant") > seuil)
        .select(*alerte("montant", score(F.col("montant"), seuil)))
    )


def rafale(transactions, seuil=SEUIL_RAFALE):
    """Rafale : toute transaction à partir de la 6e, dans une fenêtre d'une minute.

    collect_set élimine les doublons Kafka (même tx_id, même ts). Le rang suit l'heure
    des paiements, pas leur ordre d'arrivée : six paiements reçus ensemble ou un par un
    donnent la même alerte. Une transaction peut sortir de plusieurs fenêtres.
    La détection garde toujours le seuil par défaut ; seule l'évaluation en essaie d'autres.
    """
    fenetres = (
        transactions.withWatermark("ts", f"{WATERMARK_S} seconds")
        .groupBy(F.window("ts", "1 minute", "10 seconds"), "carte_id")
        .agg(F.sort_array(F.collect_set(F.struct("ts", "tx_id"))).alias("paiements"))
    )
    rang = F.col("position") + 1  # posexplode compte à partir de 0
    return (
        fenetres.where(F.size("paiements") >= seuil)
        .select("carte_id", F.posexplode("paiements").alias("position", "p"))
        .where(rang >= seuil)
        .select("carte_id", "p.*", "position")
        .select(*alerte("rafale", score(rang, F.lit(seuil))))
    )
