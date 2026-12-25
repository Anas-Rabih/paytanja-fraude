"""Le DAG, testé avec le Python d'Airflow (make test-airflow). Sans pytest, absent de cet environnement."""
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dags"))

from airflow.timetables.base import DataInterval, TimeRestriction  # noqa: E402
from airflow.timetables.trigger import CronTriggerTimetable  # noqa: E402
from pipeline_paytanja import dag  # noqa: E402


def prochain(timetable):
    """Lancement prévu après celui du 24 à 00:30, et le ds qu'il reçoit."""
    precedent = DataInterval(datetime(2026, 12, 23, 0, 30, tzinfo=timezone.utc),
                             datetime(2026, 12, 24, 0, 30, tzinfo=timezone.utc))
    info = timetable.next_dagrun_info(
        last_automated_data_interval=precedent,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=True))
    return info.run_after, info.logical_date.strftime("%Y-%m-%d")


class TestDag(unittest.TestCase):
    def test_ds_est_la_veille_du_lancement(self):
        lancement, ds = prochain(dag.timetable)
        self.assertEqual(lancement, datetime(2026, 12, 25, 0, 30, tzinfo=timezone.utc))
        self.assertEqual(ds, "2026-12-24")
        self.assertEqual(ds, str(lancement.date() - timedelta(days=1)))

    def test_temoin_un_cron_simple_donnerait_le_jour_meme(self):
        """Ce que fait Airflow 3 par défaut avec "30 0 * * *" ou "@daily" : le piège évité."""
        lancement, ds = prochain(CronTriggerTimetable("30 0 * * *", timezone="UTC"))
        self.assertEqual(ds, str(lancement.date()))

    def test_planning(self):
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)

    def test_ordre_et_blocage(self):
        ordre = ["silver", "controle_qualite", "gold_kpi", "gold_moyenne_carte"]
        for amont, aval in zip(ordre, ordre[1:]):
            self.assertEqual(dag.get_task(aval).upstream_task_ids, {amont})
            # défaut d'Airflow : une tâche ne part que si la précédente a réussi
            self.assertEqual(dag.get_task(aval).trigger_rule, "all_success")
        self.assertEqual(dag.get_task("controle_qualite").retries, 0)

    def test_chaque_tache_lance_un_programme_du_projet_avec_ds(self):
        for t in dag.tasks:
            self.assertRegex(t.bash_command, r"\.venv/bin/python -u -m jobs\.\w+ \{\{ ds \}\}$")


if __name__ == "__main__":
    unittest.main()
