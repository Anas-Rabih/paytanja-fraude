"""Calcul de gold.moyenne_carte."""
from decimal import Decimal

from jobs import moyenne_carte


def test_moyenne_exclut_dix_fois_la_mediane(spark):
    lignes = [("A", Decimal(m)) for m in (90, 100, 110, 1000, 1001)] + [("B", Decimal(50))]
    resultat = {l.carte_id: l for l in moyenne_carte.calculer(
        spark.createDataFrame(lignes, "carte_id STRING, montant DECIMAL(12,2)")).collect()}
    # médiane de A = 110 : seuil 1100, rien d'exclu
    assert (resultat["A"].moyenne, resultat["A"].nb_exclus) == (Decimal("460.200000"), 0)
    assert resultat["B"].moyenne == 50
    lignes = [("A", Decimal(m)) for m in (90, 100, 100, 110, 1001)]
    a = moyenne_carte.calculer(spark.createDataFrame(lignes, "carte_id STRING, montant DECIMAL(12,2)")).first()
    assert (a.moyenne, a.nb_gardes, a.nb_exclus) == (100, 4, 1)
