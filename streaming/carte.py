"""Affiche les 20 dernières transactions d'une carte et le temps de réponse de Cassandra."""
import sys
import time

from streaming import cassandra

NB = 20
# Une seule partition, déjà triée : ni ALLOW FILTERING, ni ORDER BY
LECTURE = f"SELECT ts, montant, commercant_id, ville, tx_id FROM {cassandra.TABLE} WHERE carte_id = ? LIMIT {NB}"


def main():
    if len(sys.argv) != 2 or not sys.argv[1]:
        raise SystemExit("Indiquer une carte : make carte CARTE=C0042")
    session = cassandra.connecter_ou_quitter()
    if cassandra.identifiant(session) is None:
        raise SystemExit(f"Table {cassandra.TABLE} absente : lancer make up.")
    lecture = session.prepare(LECTURE)
    debut = time.perf_counter()  # sans la connexion ni la préparation, faites une seule fois
    lignes = session.execute(lecture, (sys.argv[1],)).all()
    duree_ms = (time.perf_counter() - debut) * 1000

    print(f"{'ts (UTC)':<25}{'montant':>10}  {'commerçant':<12}{'ville':<12}tx_id")
    for l in lignes:
        print(f"{l.ts.isoformat(' ', 'milliseconds'):<25}{l.montant:>10}  "
              f"{l.commercant_id or '-':<12}{l.ville or '-':<12}{l.tx_id}")
    print(f"{len(lignes)} transactions, une requête, {duree_ms:.1f} ms, cohérence {cassandra.COHERENCE}")
    session.cluster.shutdown()


if __name__ == "__main__":
    main()
