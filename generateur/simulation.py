"""Simulation des paiements PayTanja, sans dépendance à Kafka (donc testable seule).

Chaque carte a une ville et une moyenne de dépense. Ses paiements normaux sont
espacés de 14 à 34 s : avec un tirage uniforme des cartes (producteur du cours),
près de 10 % des paiements normaux déclencheraient la règle « rafale ».
"""
import heapq
import itertools
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

NB_CARTES = 500
NB_COMMERCANTS = 100
ESPACEMENT_S = (14, 34)  # moyenne 24 s, soit environ 20,8 tx/s pour 500 cartes

VILLES = {
    "Tanger": (35.7595, -5.8340),
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Fès": (34.0181, -5.0078),
    "Marrakech": (31.6295, -7.9811),
    "Agadir": (30.4278, -9.5981),
}

P_FRAUDE_MONTANT = 0.0015         # part des paiements normaux remplacés
P_GROS_ACHAT = 0.0005             # gros achat légitime : fausse alerte possible
INTERVALLE_RAFALE_S = 60          # une rafale frauduleuse par minute en moyenne
INTERVALLE_RAFALE_LEGITIME_S = 600


@dataclass(frozen=True)
class Carte:
    carte_id: str
    ville: str
    moyenne: float


def creer_cartes(graine=42):
    """Profils stables d'un lancement à l'autre, sinon la moyenne Gold serait fausse."""
    r = random.Random(graine)
    villes = list(VILLES)
    return [
        Carte(f"C{i:04d}", r.choice(villes), round(r.uniform(80, 800), 2))
        for i in range(1, NB_CARTES + 1)
    ]


def creer_commercants():
    """100 commerçants répartis dans les 6 villes."""
    par_ville = {v: [] for v in VILLES}
    for i, ville in zip(range(1, NB_COMMERCANTS + 1), itertools.cycle(VILLES)):
        par_ville[ville].append(f"M{i:03d}")
    return par_ville


def horodatage(t):
    d = datetime.fromtimestamp(t, timezone.utc)
    return d.isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Simulateur:
    """Produit sans fin des couples (instant, transaction) dans l'ordre du temps."""

    def __init__(self, debut, graine=None):
        # graine=None en réel. Les tx_id viennent toujours de uuid4 : des identifiants
        # rejoués après une relance seraient éliminés à tort par le MERGE.
        self.r = random.Random(graine)
        self.cartes = creer_cartes()
        self.commercants = creer_commercants()
        self._ordre = itertools.count()
        self._file = []
        for c in self.cartes:
            self._planifier(debut + self.r.uniform(0, ESPACEMENT_S[1]), "normal", c)
        self._planifier(debut + self.r.expovariate(1 / INTERVALLE_RAFALE_S), "rafale", None)
        self._planifier(
            debut + self.r.expovariate(1 / INTERVALLE_RAFALE_LEGITIME_S), "rafale_legitime", None
        )

    def _planifier(self, t, genre, carte):
        heapq.heappush(self._file, (t, next(self._ordre), genre, carte))

    def _transaction(self, t, carte, montant, fraude=None):
        lat, lon = VILLES[carte.ville]
        return {
            "tx_id": str(uuid.uuid4()),
            "carte_id": carte.carte_id,
            "commercant_id": self.r.choice(self.commercants[carte.ville]),
            "ville": carte.ville,
            "lat": lat,
            "lon": lon,
            "montant": round(max(montant, 1.0), 2),
            "ts": horodatage(t),
            "fraude_injectee": fraude,  # évaluation uniquement, jamais lu par les règles
        }

    def _montant_normal(self, carte):
        return self.r.gammavariate(4, carte.moyenne / 4)

    def __iter__(self):
        return self

    def __next__(self):
        while True:
            t, _, genre, carte = heapq.heappop(self._file)
            if genre in ("rafale", "rafale_legitime"):
                self._lancer_rafale(t, genre)
                continue
            if genre == "normal":
                self._planifier(t + self.r.uniform(*ESPACEMENT_S), "normal", carte)
                return t, self._paiement_normal(t, carte)
            fraude = "rafale" if genre == "tx_rafale" else None
            return t, self._transaction(t, carte, self._montant_normal(carte), fraude)

    def _paiement_normal(self, t, carte):
        x = self.r.random()
        if x < P_FRAUDE_MONTANT:
            return self._transaction(t, carte, carte.moyenne * self.r.uniform(11, 30), "montant")
        if x < P_FRAUDE_MONTANT + P_GROS_ACHAT:
            return self._transaction(t, carte, carte.moyenne * self.r.uniform(6, 14))
        return self._transaction(t, carte, self._montant_normal(carte))

    def _lancer_rafale(self, t, genre):
        """6 à 10 paiements rapprochés sur une carte, puis planification de la suivante."""
        frauduleuse = genre == "rafale"
        carte = self.r.choice(self.cartes)
        instant = t
        for _ in range(self.r.randint(6, 10)):
            self._planifier(instant, "tx_rafale" if frauduleuse else "tx_legitime", carte)
            instant += self.r.uniform(2, 6)
        moyenne = INTERVALLE_RAFALE_S if frauduleuse else INTERVALLE_RAFALE_LEGITIME_S
        self._planifier(t + self.r.expovariate(1 / moyenne), genre, None)
