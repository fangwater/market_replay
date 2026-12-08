import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

try:
    from scripts import usstock_replay_server as replay
except ModuleNotFoundError as error:
    if error.name not in {"pandas_market_calendars", "pyarrow", "pymysql"}:
        raise
    raise unittest.SkipTest("requires deploy/usstock-replay-requirements.txt") from error


def ib_minute(session, con_id, minute, price, volume=0.25):
    time = session.start + timedelta(minutes=minute)
    return (con_id, "SAME", "NYSE", time.replace(tzinfo=None), int(time.timestamp()) * 1000,
            price, price + 1, price - 1, price + 0.5, volume)


class UsstockReplayTests(unittest.TestCase):
    def test_exchange_calendar_close_and_dst(self):
        thanksgiving = replay.sessions(date(2026, 11, 26), date(2026, 11, 28))
        self.assertEqual([(session.day.day, session.minutes) for session in thanksgiving], [(27, 210)])
        fall_dst = replay.sessions(date(2026, 10, 30), date(2026, 11, 2))
        self.assertEqual([(session.start.hour, session.minutes) for session in fall_dst], [(13, 390), (14, 390)])

    def test_multifrequency_bars_keep_gaps_and_contract_identity(self):
        session, = replay.sessions(date(2026, 11, 27), date(2026, 11, 27))
        rows = [ib_minute(session, "123", minute, 100 + minute) for minute in [0, 1, 3, 4, 5, 6, 7, 8]]
        rows.append(ib_minute(session, "456", 0, 200))
        rows.append(ib_minute(session, "456", 1, 200, volume=-1))
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            counts, stats = replay.write_session(path, session, rows)
            self.assertEqual(counts, {"1min": 9, "5min": 4, "15min": 3, "1h": 3, "1day": 2})
            self.assertEqual(stats, dict(source_rows=10, rejected_rows=1, contracts=2, full_session_contracts=0))
            five = replay.pq.read_table(path / "baseline_data_5min.parquet").to_pylist()
            self.assertEqual([row["source_minutes"] for row in five], [2, 5, 1, 1])
            day = replay.pq.read_table(path / "baseline_data_1day.parquet").to_pylist()
            self.assertEqual([row["con_id"] for row in day], ["123", "456"])
            self.assertEqual([day[0][field] for field in ("open", "high", "low", "close", "volume")],
                             [100, 109, 99, 108.5, 2])

    def test_publish_idempotently_and_keep_previous_version_on_failure(self):
        session, = replay.sessions(date(2026, 12, 7), date(2026, 12, 7))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            published = root / session.partition
            first = [ib_minute(session, "123", 0, 100)]
            with patch.object(replay, "stock_rows", return_value=first):
                manifest = replay.export_session(None, [], root, session)
                previous = published.resolve()
                self.assertEqual(manifest, replay.export_session(None, [], root, session))
            with patch.object(replay, "stock_rows", return_value=[ib_minute(session, "123", 0, 0)]):
                with self.assertRaisesRegex(ValueError, "all IB minutes rejected"):
                    replay.export_session(None, [], root, session)
            self.assertEqual(published.resolve(), previous)
            self.assertEqual(json.loads((published / "manifest.json").read_text()), manifest)
            with patch.object(replay, "stock_rows", return_value=first + [ib_minute(session, "123", 1, 101)]):
                revised = replay.export_session(None, [], root, session)
            self.assertEqual(revised["rows"]["1min"], 2)
            self.assertNotEqual(published.resolve(), previous)
            self.assertTrue((previous / "manifest.json").is_file())
