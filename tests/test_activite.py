"""Journal d'activité de la détection."""
import time

from streaming import activite


def test_une_periode_par_lancement(tmp_path):
    assert activite.periodes(tmp_path / "absent") == []
    avant = time.time()
    for _ in range(2):
        battre = activite.enregistreur(tmp_path)
        time.sleep(0.05)
        battre()
        time.sleep(0.05)
    (tmp_path / "1.000.tmp").write_text("")  # arrêt brutal pendant une écriture : ignoré
    (d1, f1), (d2, f2) = activite.periodes(tmp_path)
    assert avant - 0.001 <= d1.timestamp() < f1.timestamp() < d2.timestamp() < f2.timestamp() <= time.time()
