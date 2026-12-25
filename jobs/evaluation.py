"""Précision et rappel de chaque règle : make evaluation DATE=2026-12-24. Lecture seule.

Seul programme qui utilise fraude_injectee : on compare l'étiquette posée par le générateur
(Silver) aux alertes réellement envoyées par la détection (Bronze).
Ne comptent que les paiements passés par Kafka, donc pas l'amorçage, et faits pendant que la
détection tournait.
"""
import argparse
import math
from datetime import date

from pyspark.sql import Window
from pyspark.sql import functions as F

from jobs import controle_qualite, gold, moyenne_carte, silver
from streaming import activite, bronze, regles
from streaming.session import creer_session

ECART_RAFALE_MS = 60_000  # deux paiements de rafale plus proches que cela : même rafale
FACTEURS = (8, 10, 12)
SEUILS = (5, 6, 7, 8)  # rang du premier paiement signalé ; 6 = « plus de 5 »
Z = 1.959964  # loi normale, 95 %

CAUSES = {
    "montant": ("gros achats légitimes", "fraudes d'un autre type"),
    "rafale": ("paiements normaux pris dans une rafale frauduleuse", "rafales légitimes",
               "fraudes d'un autre type"),
}


def ratio(k, n):
    return k / n if n else None  # sans alerte, la précision n'existe pas : ce n'est pas 0


def wilson(k, n):
    """Intervalle de confiance à 95 % d'une proportion. Reste dans [0, 1] et reste utile quand
    k = n, là où l'intervalle classique p ± z·√(p(1-p)/n) aurait une largeur nulle."""
    if not n:
        return None
    p, z2 = k / n, Z * Z
    centre = (p + z2 / (2 * n)) / (1 + z2 / n)
    demi = Z * math.sqrt(p * (1 - p) / n + z2 / (4 * n * n)) / (1 + z2 / n)
    return max(0.0, centre - demi), min(1.0, centre + demi)


def preparer(transactions, periodes):
    """Ajoute à chaque paiement ce qui ne dépend pas de la règle évaluée.

    Le calcul porte sur tous les paiements, avant de filtrer la période : une rafale commencée
    juste avant est ainsi reconnue comme coupée, au lieu de passer pour une petite rafale manquée.
    """
    dans_periode = F.lit(False)
    for debut, fin in periodes:
        dans_periode |= F.col("ts").between(F.lit(debut), F.lit(fin))
    ms = F.unix_millis("ts")
    # Une fenêtre de la règle dure 1 min : seuls les paiements de la minute précédente ont pu compter
    minute = Window.partitionBy("carte_id").orderBy(ms).rangeBetween(-(ECART_RAFALE_MS - 1), 0)
    etiquette = Window.partitionBy("carte_id", "fraude_injectee").orderBy(ms, "tx_id")
    ecart = ms - F.lag(ms).over(etiquette)
    nouvelle = F.when(ecart < ECART_RAFALE_MS, 0).otherwise(1)  # premier paiement : écart NULL, donc 1
    return (
        transactions
        .withColumn("dans_periode", dans_periode)
        .withColumn("rafale_autour", F.count_if(F.col("fraude_injectee") == "rafale").over(minute) > 0)
        .withColumn("nouvelle", nouvelle)
        .withColumn("rafale", F.sum("nouvelle").over(etiquette))
        .withColumn("rafale_entiere", F.min("dans_periode").over(
            Window.partitionBy("carte_id", "fraude_injectee", "rafale")))
        .drop("nouvelle")
    )


def mesurer(prepares, signalees, regle):
    """Compare l'étiquette aux transactions signalées par une règle (colonne tx_id)."""
    lignes = prepares.join(
        signalees.select("tx_id").distinct().withColumn("signalee", F.lit(True)), "tx_id", "left"
    ).withColumn("signalee", F.coalesce("signalee", F.lit(False)))
    fraude = F.col("fraude_injectee").eqNullSafe(regle)
    signalee, normale = F.col("signalee"), F.col("fraude_injectee").isNull()
    autour = F.col("rafale_autour")
    causes = {
        "gros achats légitimes": normale,
        "paiements normaux pris dans une rafale frauduleuse": normale & autour,
        # Les paiements normaux d'une carte sont espacés d'au moins 14 s, donc 5 par minute au plus :
        # sans rafale frauduleuse, la règle ne peut être déclenchée que par une rafale légitime
        "rafales légitimes": normale & ~autour,
        "fraudes d'un autre type": ~normale,
    }
    r = lignes.where("dans_periode").agg(
        F.count_if(fraude & signalee).alias("vp"),
        F.count_if(~fraude & signalee).alias("fp"),
        F.count_if(fraude & ~signalee).alias("fn"),
        *[F.count_if(~fraude & signalee & causes[c]).alias(c) for c in CAUSES[regle]],
    ).first().asDict()
    resultat = {"vp": r["vp"], "fp": r["fp"], "fn": r["fn"], "causes": {c: r[c] for c in CAUSES[regle]}}
    if regle == "rafale":
        resultat["rafales"], resultat["rafales_detectees"] = (
            lignes.where(fraude & F.col("rafale_entiere")).groupBy("carte_id", "rafale")
            .agg(F.max("signalee").alias("detectee"))
            .agg(F.count("*"), F.count_if("detectee")).first())
    return resultat


def charger(spark, jour):
    """Paiements du jour dans Silver, venus de Kafka. Refuse un Silver absent, invalide ou périmé."""
    if not spark.catalog.tableExists(silver.TABLE):
        raise SystemExit(f"Silver est absent : lancer make batch DATE={jour}.")
    volume = controle_qualite.exiger(spark, jour)["volume"]
    de_bronze = spark.table(bronze.TABLE).alias("c").where(bronze.filtre_jours([jour]))
    if de_bronze.select("tx_id").distinct().count() != volume:
        raise SystemExit(f"Silver n'est pas à jour avec Bronze : lancer make batch DATE={jour}.")
    # Seul Bronze sait d'où vient un paiement : l'amorçage n'a pas d'offset Kafka
    de_kafka = de_bronze.where("c.kafka_offset IS NOT NULL").select("tx_id")
    return (spark.table(silver.TABLE).where(F.col("jour") == F.lit(jour))
            .select("tx_id", "carte_id", "montant", "ts", "fraude_injectee")
            .join(de_kafka, "tx_id", "left_semi"))


def evaluer(spark, jour, periodes):
    """Retourne le nombre de paiements comptés, les mesures réelles, la sensibilité et le contrôle."""
    prepares = preparer(charger(spark, jour), periodes).persist()
    comptes = {l.tx_id for l in prepares.where("dans_periode").select("tx_id").collect()}
    if not comptes:
        raise SystemExit(f"Aucun paiement du {jour} n'a été fait pendant que la détection tournait.")
    alertes = gold.alertes_du_jour(spark, jour)
    entree = prepares.select(*regles.CHAMPS)  # les règles ne voient pas l'étiquette
    # Celles que la détection lisait ce jour-là, pas celles que make batch vient de calculer avec lui
    moyennes = moyenne_carte.derniere(spark, avant=jour).select("carte_id", "moyenne").persist()

    recalculs = {
        "montant": {f: regles.montant(entree, moyennes, f) for f in FACTEURS},
        "rafale": {s: regles.rafale(entree, s) for s in SEUILS},
    }
    reel, sensibilite, controle = {}, {}, {}
    for regle, actuel in (("montant", regles.FACTEUR_MONTANT), ("rafale", regles.SEUIL_RAFALE)):
        envoyees = alertes.where(F.col("regle") == regle)
        reel[regle] = mesurer(prepares, envoyees, regle)
        sensibilite[regle] = {v: mesurer(prepares, s, regle) for v, s in recalculs[regle].items()}
        recues, attendues = ({l.tx_id for l in lot.select("tx_id").collect()} & comptes
                             for lot in (envoyees, recalculs[regle][actuel]))
        controle[regle] = len(attendues - recues), len(recues - attendues)
    prepares.unpersist()
    return {"paiements": len(comptes), "reel": reel, "sensibilite": sensibilite, "controle": controle}


def pourcent(k, n, intervalle=True):
    if not n:
        return "non défini"
    texte = f"{100 * ratio(k, n):.1f} %"
    if intervalle:
        bas, haut = wilson(k, n)
        texte += f" [{100 * bas:.1f} ; {100 * haut:.1f}]"
    return texte


def afficher(jour, periodes, resultat):
    print(f"\nÉvaluation du {jour} : {resultat['paiements']} paiements faits pendant la détection")
    for debut, fin in periodes:
        print(f"  détection active du {debut:%d/%m %H:%M:%S} au {fin:%d/%m %H:%M:%S} UTC")

    print("\nPar transaction, intervalles de confiance à 95 % (Wilson)")
    print(f"{'règle':<9}{'vrais pos.':>11}{'fausses al.':>13}{'manquées':>10}"
          f"{'précision':>25}{'rappel':>25}")
    for regle, m in resultat["reel"].items():
        print(f"{regle:<9}{m['vp']:>11}{m['fp']:>13}{m['fn']:>10}"
              f"{pourcent(m['vp'], m['vp'] + m['fp']):>25}{pourcent(m['vp'], m['vp'] + m['fn']):>25}")
    r = resultat["reel"]["rafale"]
    print(f"\nRappel par rafale : {r['rafales_detectees']} rafales détectées sur {r['rafales']}, "
          f"{pourcent(r['rafales_detectees'], r['rafales'])}")
    print("Les paiements d'une même rafale ne sont pas indépendants : pour la règle rafale,\n"
          "les intervalles par transaction sont trop étroits, celui par rafale est le plus fiable.")

    print("\nFausses alertes")
    for regle, m in resultat["reel"].items():
        for cause, nb in m["causes"].items():
            print(f"  {regle:<9}{cause:<52}{nb:>6}")

    print("\nSensibilité, règles recalculées sur Silver (* = règle actuelle)")
    print(f"{'réglage':<22}{'précision':>12}{'rappel':>12}{'par rafale':>12}")
    for regle, nom, actuel in (("montant", "montant, facteur", regles.FACTEUR_MONTANT),
                               ("rafale", "rafale, seuil", regles.SEUIL_RAFALE)):
        for valeur, m in resultat["sensibilite"][regle].items():
            par_rafale = pourcent(m["rafales_detectees"], m["rafales"], False) if "rafales" in m else ""
            print(f"{f'{nom} {valeur}' + (' *' if valeur == actuel else ''):<22}"
                  f"{pourcent(m['vp'], m['vp'] + m['fp'], False):>12}"
                  f"{pourcent(m['vp'], m['vp'] + m['fn'], False):>12}{par_rafale:>12}")
    print("Seuil de rafale : rang du premier paiement signalé, donc 6 = « plus de 5 par minute ».")

    print("\nContrôle : la règle actuelle recalculée doit redonner les alertes réellement envoyées")
    for regle, (manquantes, en_trop) in resultat["controle"].items():
        etat = "identiques" if not manquantes and not en_trop else (
            f"ÉCART, {manquantes} attendues mais absentes de Bronze, {en_trop} reçues mais non recalculées")
        print(f"  {regle:<9}{etat}")
    if any(map(any, resultat["controle"].values())):
        print("  Causes possibles : historique ou détection arrêtés trop tôt, moyennes changées en cours de jour.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jour", type=date.fromisoformat, help="AAAA-MM-JJ")
    jour = parser.parse_args().jour
    periodes = [(d, f) for d, f in activite.periodes() if d.date() <= jour <= f.date()]
    if not periodes:
        raise SystemExit(f"La détection n'a pas tourné le {jour}, d'après {activite.DOSSIER}.")
    spark = creer_session("paytanja-evaluation", memoire="1g", taches=4)
    resultat = evaluer(spark, jour, periodes)
    afficher(jour, periodes, resultat)
    spark.stop()


if __name__ == "__main__":
    main()
