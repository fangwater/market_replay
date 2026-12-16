import gzip
import json
import os
import tempfile
import unittest
from datetime import date
from pathlib import Path

from scripts import usstock_raw_daily as raw

DAILY_HEADER = (b"#RIC,Domain,Date-Time,GMT Offset,Type,MsgClass/FID number,UpdateType/Action,FID Name,"
                b"FID Value,FID Enum String,PE Code,Template Number,Key/Msg Sequence Number,"
                b"Alias Underlying RIC,Number of FIDs\n")


def write_mirror_file(root, ric, day, body=b""):
    path = Path(root) / ric / f"{ric}_{day}_raw.csv.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(DAILY_HEADER + body))
    sidecar = path.with_name(path.name + raw.SIDECAR)
    sidecar.write_text(json.dumps(dict(bytes=path.stat().st_size, sha256=f"sha-{ric}-{day}")))
    return path


MESSAGE = b"AAA.O,Market Price,2026-09-01T13:30:00.1Z,-4,Raw,UPDATE,TRADE,,,,74,,4,,1\n,,,,FID,6,,TRDPRC_1,1,\n"


class RawDailyTests(unittest.TestCase):
    def test_month_period_has_exclusive_natural_month_end(self):
        self.assertEqual(raw.month_period(date(2026, 12, 1)), ("2026-12-01_2027-01-01", date(2027, 1, 1)))
        self.assertEqual(raw.month_period(date(2026, 2, 1))[0], "2026-02-01_2026-03-01")

    def test_package_orders_base_parts_then_ric_days_and_skips_header_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            mirror, data = Path(tmp, "mirror"), Path(tmp, "data")
            base = Path(tmp, "base")
            base.mkdir()
            for part in (1, 0):
                (base / f"merged-Data-part-{part:06d}.csv.gz").write_bytes(b"x")
            write_mirror_file(mirror, "BBB.N", "2026-08-14", MESSAGE)
            write_mirror_file(mirror, "AAA.O", "2026-08-15", MESSAGE)
            write_mirror_file(mirror, "AAA.O", "2026-08-14", MESSAGE)
            write_mirror_file(mirror, "AAA.O", "2026-08-16")  # weekend header-only file
            write_mirror_file(mirror, "AAA.O", "2026-09-01", MESSAGE)  # outside the period
            period, parts = raw.package(mirror, data, date(2026, 7, 1), date(2026, 9, 1), base, date(2026, 8, 14))
            self.assertEqual((period, parts), ("2026-07-01_2026-09-01", 5))
            out = data / (raw.PACKAGE_PREFIX + period)
            targets = [Path(os.readlink(out / f"merged-Data-part-{i:06d}.csv.gz")).name for i in range(5)]
            self.assertEqual(targets, ["merged-Data-part-000000.csv.gz", "merged-Data-part-000001.csv.gz",
                                       "AAA.O_2026-08-14_raw.csv.gz", "AAA.O_2026-08-15_raw.csv.gz",
                                       "BBB.N_2026-08-14_raw.csv.gz"])
            listing = json.loads((out / "package.json").read_text())
            self.assertEqual(listing["skipped"], [dict(ric="AAA.O", day="2026-08-16", reason="header only")])

    def test_ready_days_wait_for_every_ric_until_grace(self):
        with tempfile.TemporaryDirectory() as mirror:
            for ric in ("AAA.O", "BBB.N"):
                write_mirror_file(mirror, ric, "2026-12-01", MESSAGE)
                write_mirror_file(mirror, ric, "2026-12-10", MESSAGE)
            write_mirror_file(mirror, "AAA.O", "2026-12-11", MESSAGE)
            write_mirror_file(mirror, "AAA.O", "2026-12-02", MESSAGE)
            write_mirror_file(mirror, "AAA.O", "2026-12-12", MESSAGE)  # today: never ready
            days, partial = raw.ready_days(mirror, ["AAA.O", "BBB.N"], date(2026, 12, 1), date(2026, 12, 12), 3)
            self.assertEqual(days, [date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 10)])
            self.assertEqual(partial, {"2026-12-02": ["BBB.N"]})

    def test_month_fingerprint_changes_with_revision(self):
        with tempfile.TemporaryDirectory() as mirror:
            path = write_mirror_file(mirror, "AAA.O", "2026-12-01", MESSAGE)
            before = raw.month_fingerprint(mirror, date(2026, 12, 1), date(2026, 12, 31))
            sidecar = path.with_name(path.name + raw.SIDECAR)
            sidecar.write_text(json.dumps(dict(bytes=path.stat().st_size, sha256="revised")))
            self.assertNotEqual(before, raw.month_fingerprint(mirror, date(2026, 12, 1), date(2026, 12, 31)))

    def test_publish_tree_replaces_files_and_skips_shared_links(self):
        with tempfile.TemporaryDirectory() as tmp:
            staging, production = Path(tmp, "staging"), Path(tmp, "production")
            (production / "_audit").mkdir(parents=True)
            (production / "_audit" / "202612.json").write_text("cached")
            (production / "NASDAQ" / "AAA.O").mkdir(parents=True)
            (production / "NASDAQ" / "AAA.O" / "20261201.parquet").write_text("old")
            (staging / "_audit").mkdir(parents=True)
            os.link(production / "_audit" / "202612.json", staging / "_audit" / "202612.json")
            (staging / "_audit" / "202612.json.lock").write_text("")
            (staging / "NASDAQ" / "AAA.O").mkdir(parents=True)
            (staging / "NASDAQ" / "AAA.O" / "20261201.parquet").write_text("revised")
            (staging / "NASDAQ" / "AAA.O" / "20261202.parquet").write_text("new")
            self.assertEqual(raw.publish_tree(staging, production), 2)
            self.assertEqual((production / "NASDAQ" / "AAA.O" / "20261201.parquet").read_text(), "revised")
            self.assertEqual((production / "NASDAQ" / "AAA.O" / "20261202.parquet").read_text(), "new")
            self.assertFalse((production / "_audit" / "202612.json.lock").exists())

    def test_corrupt_source_is_unusable_and_not_exported(self):
        with tempfile.TemporaryDirectory() as mirror:
            good = write_mirror_file(mirror, "AAA.O", "2026-09-21", MESSAGE)
            bad = write_mirror_file(mirror, "BBB.N", "2026-09-21", MESSAGE)
            bad.write_bytes(bad.read_bytes()[:-12] + b"\x00" * 12)  # broken deflate tail
            meta = json.loads(bad.with_name(bad.name + raw.SIDECAR).read_text())
            meta["bytes"] = bad.stat().st_size
            raw.write_sidecar(bad, meta)
            self.assertTrue(raw.gzip_intact(good))
            self.assertFalse(raw.gzip_intact(bad))
            inventory = raw.local_inventory(mirror, date(2026, 9, 1), date(2026, 9, 30))
            self.assertEqual([(ric, str(day)) for ric, day, _ in inventory], [("AAA.O", "2026-09-21")])
            self.assertEqual(raw.corrupt_sources(mirror), ["BBB.N_2026-09-21_raw.csv.gz"])
            config = dict(mirror_root=mirror, daily_source_start="2026-08-14")
            sessions = {date(2026, 9, 21): (0, 1), date(2026, 8, 13): (0, 1)}
            self.assertEqual(raw.missing_daily_sources(config, ["AAA.O", "BBB.N", "CCC.P"], sessions),
                             {("BBB.N", date(2026, 9, 21)), ("CCC.P", date(2026, 9, 21))})

    def test_daily_cycle_finalizes_closed_months_and_publishes_open_sessions_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            mirror_root, rocksdb_root = tmp / "mirror", tmp / "rocksdb"
            for day in range(1, 31):
                write_mirror_file(mirror_root, "AAA.O", f"2026-11-{day:02d}", MESSAGE)
            for day in range(1, 5):
                write_mirror_file(mirror_root, "AAA.O", f"2026-12-{day:02d}", MESSAGE)
            config = dict(mirror_root=str(mirror_root), rocksdb_root=str(rocksdb_root), runtime_root=str(tmp / "rt"),
                          output_parent=str(tmp / "out"), source_root="http://unused/", calendar="unused",
                          daily_first_month="2026-11-01", first_size_reference=str(tmp / "oct"), grace_days=3)
            calls = []

            def closed(config, month, log_dir, report):
                calls.append(("month", str(month)))
                (rocksdb_root / raw.month_period(month)[0]).mkdir(parents=True)
                return dict(final=True, final_fingerprint=raw.month_fingerprint(
                    mirror_root, month, date(2026, 11, 30)), last_ready_day="2026-11-30")

            def day(config, day, reference, log_dir, report):
                calls.append(("day", str(day), Path(reference).name))

            sessions = {date(2026, 12, d): (0, 1) for d in (1, 2, 3)}  # 12-04 not closed yet
            originals = (raw.mirror, raw.publish_closed_month, raw.publish_day, raw.calendar_sessions,
                         raw.datetime)

            class Now(raw.datetime):
                @classmethod
                def now(cls, tz=None):
                    return raw.datetime(2026, 12, 5, 12, tzinfo=tz)

            raw.mirror = lambda *a, **k: dict(rics=["AAA.O"], listed=0, changed=[], failures=[])
            raw.publish_closed_month, raw.publish_day, raw.datetime = closed, day, Now
            raw.calendar_sessions = lambda calendar, start, end: {
                d: v for d, v in sessions.items() if start <= d <= end}
            try:
                reports = []
                raw.daily_cycle(config, report=lambda **kw: reports.append(kw))
                self.assertEqual(calls, [("month", "2026-11-01"), ("day", "2026-12-01", "2026-11-01_2026-12-01"),
                                         ("day", "2026-12-02", "2026-11-01_2026-12-01"),
                                         ("day", "2026-12-03", "2026-11-01_2026-12-01")])
                self.assertEqual(reports[-1]["latest_published_day"], "2026-12-03")
                calls.clear()
                raw.daily_cycle(config)
                self.assertEqual(calls, [])  # nothing changed: nothing republished
                path = mirror_root / "AAA.O" / "AAA.O_2026-12-02_raw.csv.gz"
                raw.write_sidecar(path, dict(json.loads(path.with_name(path.name + raw.SIDECAR).read_text()),
                                             sha256="revised"))
                raw.daily_cycle(config)  # a revised file republishes the sessions that read it
                self.assertEqual([c[1] for c in calls], ["2026-12-02", "2026-12-03"])
            finally:
                (raw.mirror, raw.publish_closed_month, raw.publish_day, raw.calendar_sessions,
                 raw.datetime) = originals

    def test_daily_cycle_waits_for_previous_month_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            write_mirror_file(tmp / "mirror", "AAA.O", "2026-12-01", MESSAGE)
            config = dict(mirror_root=str(tmp / "mirror"), rocksdb_root=str(tmp / "rocksdb"),
                          runtime_root=str(tmp / "rt"), output_parent=str(tmp / "out"), source_root="x",
                          calendar="unused", daily_first_month="2026-11-01", first_size_reference="unused")
            originals = raw.mirror, raw.publish_day
            raw.mirror = lambda *a, **k: dict(rics=["AAA.O"], listed=0, changed=[], failures=[])
            raw.publish_day = lambda *a, **k: self.fail("must wait for the November DB")
            try:
                reports = []
                raw.daily_cycle(config, report=lambda **kw: reports.append(kw))
                self.assertEqual(reports[-1]["state"], "waiting")
            finally:
                raw.mirror, raw.publish_day = originals

    def test_reconcile_counts_requires_every_staged_message_in_rocksdb(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            shards, parsed, bin_dir = tmp / "shards", tmp / "parsed", tmp / "bin"
            for d in (shards, parsed, bin_dir):
                d.mkdir()
            (shards / "manifest.json").write_text(json.dumps(
                dict(complete=True, shards=[dict(logical_messages=7), dict(logical_messages=5)])))
            (parsed / "parsed_manifest.json").write_text(json.dumps(dict(source_messages=12)))
            verify = bin_dir / "usstock_lseg_raw_verify"

            def fake_meta(**meta):
                verify.write_text("#!/bin/sh\ncat <<'EOF'\n" + json.dumps(meta) + "\nEOF\n")
                verify.chmod(0o755)

            fake_meta(source_messages="12", status="complete", deferred_messages="0")
            self.assertEqual(raw.reconcile_counts(bin_dir, shards, parsed, tmp / "db")["rocksdb"], 12)
            for bad in (dict(source_messages="11", status="complete", deferred_messages="0"),
                        dict(source_messages="12", status="building", deferred_messages="0"),
                        dict(source_messages="12", status="complete", deferred_messages="1")):
                fake_meta(**bad)
                with self.assertRaises(RuntimeError):
                    raw.reconcile_counts(bin_dir, shards, parsed, tmp / "db")

    def test_writer_lock_is_exclusive(self):
        with tempfile.TemporaryDirectory() as runtime:
            config = dict(runtime_root=runtime)
            with raw.writer_lock(config):
                with self.assertRaises(BlockingIOError):
                    with raw.writer_lock(config):
                        pass


if __name__ == "__main__":
    unittest.main()
