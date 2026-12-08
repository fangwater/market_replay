import gzip
import json
import tempfile
import unittest
from datetime import UTC, date, datetime
from pathlib import Path

try:
    from scripts import usstock_replay_server as replay
except ModuleNotFoundError as error:
    if error.name not in {"pandas_market_calendars", "pyarrow"}:
        raise
    raise unittest.SkipTest("requires deploy/usstock-replay-requirements.txt") from error


class UsstockReplayTests(unittest.TestCase):
    def test_exchange_calendar_close_and_dst(self):
        now = datetime(2026, 12, 8, tzinfo=UTC)
        dates = replay.sessions(date(2026, 11, 26), date(2026, 11, 28), now)
        self.assertEqual([(day.day, (close - start) // 60) for day, (start, close) in dates.items()], [(27, 210)])
        dates = replay.sessions(date(2026, 10, 30), date(2026, 11, 2), now)
        self.assertEqual([datetime.fromtimestamp(start, UTC).hour for start, _ in dates.values()], [13, 14])

    def test_ticks_to_five_frequencies_and_immutable_versions(self):
        day = date(2026, 11, 16)
        file = replay.DailyFile("ABC.N", day, "http://test/ABC.N", "listing stamp")
        start = int(datetime(2026, 11, 16, 14, 30, tzinfo=UTC).timestamp())
        session = (start, start + 390 * 60)
        records = """#RIC,Type,Date-Time,Price,Volume
ABC.N,Trade,2026-11-16T14:29:59.999999999Z,200,100
ABC.N,Trade,2026-11-16T14:30:00.000000001Z,100,2
ABC.N,Trade,2026-11-16T14:30:00.000000001Z,101,3
ABC.N,Quote,2026-11-16T14:30:01Z,105,3
ABC.N,Correction,2026-11-16T14:30:02Z,100,2
ABC.N,Trade,2026-11-16T14:31:00Z,99,1
ABC.N,Trade,2026-11-16T14:32:00Z,,3
ABC.N,Trade,2026-11-16T14:34:00Z,102,4
ABC.N,Trade,2026-11-16T21:00:00Z,200,100
"""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "tick.csv.gz"
            source.write_bytes(gzip.compress(records.encode()))
            table, stats = replay.minute_table(source, file, session)
            self.assertEqual(stats, dict(source_rows=9, rth_trade_rows=5, rejected_trade_rows=1,
                                         rth_correction_rows=1))
            self.assertEqual(table["ts"].to_pylist(), [start, start + 60, start + 120, start + 240])
            self.assertEqual(table["open"].to_pylist(), [100, 99, None, 102])
            self.assertEqual(table["close"].to_pylist(), [101, 99, None, 102])
            self.assertEqual(table["count"].to_pylist(), [2, 1, 0, 1])
            manifest = replay.publish(root, file, session, table, stats, {"bytes": 1}, "source hash")
            partition = file.partition(root)
            first = partition.resolve()
            self.assertEqual(manifest, replay.publish(root, file, session, table, stats, {"bytes": 1}, "source hash"))
            self.assertEqual(partition.resolve(), first)
            self.assertEqual(manifest["rows"], {"1min": 4, "5min": 2, "15min": 2, "1h": 2, "1day": 1})
            paths = {frequency: root / f"baseline_data_{frequency}" / "NYSE" / "ABC.N" / "20261116.parquet"
                     for frequency in manifest["rows"]}
            for frequency, path in paths.items():
                self.assertEqual(path.resolve(), first / f"baseline_data_{frequency}.parquet")
            bar, = replay.pq.read_table(paths["1day"]).to_pylist()
            self.assertEqual([bar[key] for key in ("open", "high", "low", "close", "volume", "amount", "count")],
                             [100, 102, 99, 102, 10, 1010, 4])
            replay.publish(root, file, session, table, stats, {"bytes": 2}, "revised hash")
            self.assertNotEqual(partition.resolve(), first)
            self.assertEqual(json.loads((first / "manifest.json").read_text()), manifest)
            for frequency, path in paths.items():
                self.assertEqual(path.resolve(), partition.resolve() / f"baseline_data_{frequency}.parquet")
            paths["1day"].unlink()
            replay.publish_frequency_paths(root, file)
            self.assertTrue(paths["1day"].is_file())
