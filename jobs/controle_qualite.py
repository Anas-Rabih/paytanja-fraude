"""Contrôle qualité bloquant de Silver : une seule anomalie, et Gold n'est pas modifié."""
from pyspark.sql import functions as F

from generateur.simulation import VILLES
from jobs import silver
from jobs.commun import executer

OBLIGATOIRES = ["tx_id", "carte_id", "commercant_id", "ville", "lat", "lon", "montant", "ts"]
ANOMALIES = {  # expressions SQL ; NULL est compté une seule fois, comme champ manquant
    "tx_id en double": "count(tx_id) - count(DISTINCT tx_id)",
    "montants négatifs ou nuls": "count_if(montant <= 0)",
    "villes inconnues": f"count_if(ville NOT IN {tuple(VILLES)})",
    **{f"{c} manquant": f"count_if({c} IS NULL)" for c in OBLIGATOIRES},
}


def mesurer(spark, jours):
    """Pour chaque jour : volume et nombre de lignes par anomalie. Lit Silver une seule fois."""
    lignes = (
        spark.table(silver.TABLE).where(F.col("jour").isin(list(jours))).groupBy("jour")
        .agg(F.count("*").alias("volume"), *[F.expr(sql).alias(nom) for nom, sql in ANOMALIES.items()])
    ).collect()
    mesures = {l.jour: l.asDict() for l in lignes}
    return {j: mesures.get(j, {"volume": 0}) for j in jours}


def est_valide(mesures):
    return mesures["volume"] > 0 and not any(mesures[nom] for nom in ANOMALIES)


def exiger(spark, jour):
    """Arrête le programme si le jour est invalide. Gold l'appelle aussi avant d'écrire : même
    lancé à la main, ou après une modification de Silver, il ne publie que des données valides."""
    mesures = mesurer(spark, [jour])[jour]
    if est_valide(mesures):
        return mesures
    causes = ["aucune transaction"] if not mesures["volume"] else [
        f"{mesures[nom]} {nom}" for nom in ANOMALIES if mesures[nom]]
    raise SystemExit(f"contrôle {jour} : ÉCHEC, Gold n'est pas modifié ({' ; '.join(causes)})")


def valider(spark, jour):
    silver.creer_table(spark)
    print(f"contrôle {jour} : RÉUSSI, {exiger(spark, jour)['volume']} transactions, 0 anomalie",
          flush=True)


if __name__ == "__main__":
    executer("controle", valider)
