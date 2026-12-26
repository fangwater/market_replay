import unittest
from datetime import date

from scripts.lseg import l2_pending as l2

LISTING = '''<a href="TY_2026-12-06_normll2.csv.gz">TY_2026-12-06_normll2.csv.gz</a>    08-Dec-2026 09:36      1M
<a href="TY_2026-12-07_normll2.csv.gz">TY_2026-12-07_normll2.csv.gz</a>    23-Dec-2026 19:40    102M
<a href="TY_2026-12-08_normll2.csv.gz">TY_2026-12-08_normll2.csv.gz</a>    23-Dec-2026 23:06       0
<a href="TY_2026-12-12_normll2.csv.gz">TY_2026-12-12_normll2.csv.gz</a>    24-Dec-2026 16:41     236
'''


class L2PendingTests(unittest.TestCase):
    def test_listing_sizes(self):
        self.assertEqual(l2.parse_listing(LISTING),
                         {"2026-12-06": 1000000, "2026-12-07": 102000000, "2026-12-08": 0, "2026-12-12": 236})

    def test_late_file_is_still_planned_and_missing_one_reported_once(self):
        remote = {"TY": l2.parse_listing(LISTING), "LSU": {"2026-12-07": 236}}
        days = l2.day_range("2026-12-06", "2026-12-12")
        todo, overdue = l2.plan(remote, {("TY", "2026-12-06")}, days, date(2026, 12, 14))
        self.assertEqual(todo, [("LSU", "2026-12-07"), ("TY", "2026-12-07"), ("TY", "2026-12-12")])
        self.assertEqual(overdue, [("TY", "2026-12-08"), ("TY", "2026-12-09")])  # 12-10 is younger than 5 days
        _, again = l2.plan(remote, set(), days, date(2026, 12, 14), set(overdue))
        self.assertEqual(again, [])

    def test_groups_are_consecutive_days(self):
        rows = l2.groups([("ES", "2026-12-07"), ("TY", "2026-12-08"), ("ES", "2026-12-11")])
        self.assertEqual(rows, [("2026-12-07", "2026-12-08", "2026-12-07,2026-12-08", "ES,TY"),
                                ("2026-12-11", "2026-12-11", "2026-12-11", "ES")])

    def test_only_files_on_disk_count(self):
        log = "GOT   ES_2026-12-07_normll2.csv.gz 5\nHAVE  TY_2026-12-07_normll2.csv.gz\nWAIT  GC_2026-12-07_normll2.csv.gz (x)\n"
        self.assertEqual(l2.on_disk([log]), {("ES", "2026-12-07"), ("TY", "2026-12-07")})


if __name__ == "__main__":
    unittest.main()
