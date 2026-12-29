#!/usr/bin/env python3
"""Mirror LSEG US-stock RAW daily files and lay them out as RAW staging packages.

The DataMart publishes one gzip per RIC and UTC day under ``stock_daily/raw``.
``mirror`` copies new or revised files into a read-only local mirror with an
HTTP fingerprint sidecar. ``package`` turns one UTC date range of the mirror
into the directory layout the Rust RAW sharder reads: one symlinked
``merged-Data-part-NNNNNN.csv.gz`` per RIC-day, ordered by RIC then date, so
each RIC's source order follows the calendar.

``export`` writes ``backtest_1s_raw`` / ``baseline_data_1m_raw`` for one period
RocksDB into a staging root on the output filesystem, verifies every RIC-session
pair, then renames each file into the published roots. ``coarse`` aggregates
published RAW minutes into the 5min/15min/1h/1day ``_raw`` families the same way.
"""

import argparse
import fcntl
import gzip
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
import time
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote, unquote
from urllib.request import ProxyHandler, Request, build_opener

if __package__:
    from . import mr_config
else:
    import mr_config

RIC_DIR = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.^-]*\.(?:O|N|P|BAT)/")
PACKAGE_PREFIX = "shanghai_evolution_equities_raw_ric_list_0_raw_"
SIDECAR = ".fingerprint.json"


@dataclass(frozen=True)
class RemoteFile:
    ric: str
    day: date
    name: str
    url: str


def http_client():
    return build_opener(ProxyHandler({}))


def directory_links(client, url):
    with client.open(url, timeout=60) as response:
        html = response.read().decode()
    for href in re.findall(r'<a href="([^"]+)">', html):
        yield unquote(href)


def remote_inventory(source_root, start=None, end=None):
    client = http_client()
    root = source_root.rstrip("/") + "/"
    rics = sorted(name[:-1] for name in directory_links(client, root) if RIC_DIR.fullmatch(name))
    if not rics:
        raise ValueError(f"no RIC directories under {root}")
    files = []
    for ric in rics:
        folder = root + quote(ric) + "/"
        pattern = re.compile(re.escape(ric) + r"_(\d{4}-\d{2}-\d{2})_raw\.csv\.gz")
        for name in directory_links(client, folder):
            match = pattern.fullmatch(name)
            if not match:
                continue
            day = date.fromisoformat(match[1])
            if (start is None or day >= start) and (end is None or day <= end):
                files.append(RemoteFile(ric, day, name, folder + quote(name)))
    return rics, sorted(files, key=lambda f: (f.ric, f.day))


def fingerprint(response):
    return {"bytes": int(response.headers["Content-Length"]), "etag": response.headers.get("ETag"),
            "last_modified": response.headers.get("Last-Modified")}


def remote_head(client, url):
    with client.open(Request(url, method="HEAD"), timeout=60) as response:
        return fingerprint(response)


def local_path(mirror_root, ric, name):
    return Path(mirror_root) / ric / name


def read_sidecar(path):
    sidecar = path.with_name(path.name + SIDECAR)
    if not path.exists() or not sidecar.exists():
        return None
    meta = json.loads(sidecar.read_text())
    return meta if meta.get("bytes") == path.stat().st_size else None


def fetch(client, remote_file, mirror_root):
    """Download one file if the mirror lacks it or the source fingerprint changed."""
    path = local_path(mirror_root, remote_file.ric, remote_file.name)
    remote = remote_head(client, remote_file.url)
    old = read_sidecar(path)
    if old and {k: old.get(k) for k in remote} == remote:
        return None
    if not remote["bytes"]:
        raise ValueError(f"zero-byte source {remote_file.url}")
    path.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".part-", delete=False) as tmp:
        try:
            with client.open(remote_file.url, timeout=300) as response:
                if fingerprint(response) != remote:
                    raise ValueError("source changed after HEAD")
                while chunk := response.read(4 << 20):
                    tmp.write(chunk)
                    digest.update(chunk)
            tmp.flush()
            os.fsync(tmp.fileno())
            if os.path.getsize(tmp.name) != remote["bytes"] or remote_head(client, remote_file.url) != remote:
                raise ValueError("source changed during download")
            gzip_ok = gzip_intact(tmp.name)
            os.chmod(tmp.name, 0o444)
            os.replace(tmp.name, path)
        except BaseException:
            os.unlink(tmp.name)
            raise
    # A corrupt source file is kept (so it is not fetched again until the vendor
    # republishes it) but flagged; it never enters a package.
    meta = dict(remote, sha256=digest.hexdigest(), url=remote_file.url, revised=old is not None, gzip_ok=gzip_ok)
    write_sidecar(path, meta)
    return meta


def write_sidecar(path, meta):
    sidecar = path.with_name(path.name + SIDECAR)
    tmp = sidecar.with_name(sidecar.name + ".tmp")
    tmp.write_text(json.dumps(meta, sort_keys=True) + "\n")
    os.replace(tmp, sidecar)


def gzip_intact(path):
    """True when every gzip member of ``path`` decompresses to its end."""
    try:
        with gzip.open(path, "rb") as source:
            while source.read(16 << 20):
                pass
        return True
    except (OSError, EOFError, zlib.error):
        return False


def usable(path):
    """Sidecar of an intact mirrored file, verifying older sidecars once; else None."""
    meta = read_sidecar(path)
    if meta is None:
        return None
    if "gzip_ok" not in meta:
        meta["gzip_ok"] = gzip_intact(path)
        write_sidecar(path, meta)
    return meta if meta["gzip_ok"] else None


def mirror(source_root, mirror_root, start=None, end=None, workers=4):
    """Return the RIC-days whose local copy was created or replaced."""
    # The current UTC day is still being written upstream (zero-byte placeholders).
    today = datetime.now(UTC).date()
    end = min(end, today - timedelta(days=1)) if end else today - timedelta(days=1)
    rics, files = remote_inventory(source_root, start, end)
    client = http_client()
    changed, failures = [], []

    def task(remote_file):
        try:
            return remote_file, fetch(client, remote_file, mirror_root), None
        except Exception as error:  # report every failure, keep mirroring the rest
            return remote_file, None, str(error)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for remote_file, meta, error in pool.map(task, files):
            if error:
                logging.error("%s %s %s", remote_file.ric, remote_file.day, error)
                failures.append(dict(ric=remote_file.ric, day=str(remote_file.day), error=error))
            elif meta and not meta["gzip_ok"]:
                logging.error("corrupt source gzip %s %s", remote_file.ric, remote_file.day)
                failures.append(dict(ric=remote_file.ric, day=str(remote_file.day), error="corrupt source gzip"))
                changed.append((remote_file.ric, remote_file.day))
            elif meta:
                logging.info("%s %s %s bytes=%d", "revised" if meta["revised"] else "new",
                             remote_file.ric, remote_file.day, meta["bytes"])
                changed.append((remote_file.ric, remote_file.day))
    return dict(rics=rics, listed=len(files), changed=changed, failures=failures)


def local_inventory(mirror_root, start, end):
    """Usable RIC-days of the mirror (sidecar present, gzip intact), sorted by RIC then date."""
    found = []
    for ric_dir in sorted(Path(mirror_root).iterdir()):
        if not ric_dir.is_dir():
            continue
        pattern = re.compile(re.escape(ric_dir.name) + r"_(\d{4}-\d{2}-\d{2})_raw\.csv\.gz")
        for path in ric_dir.iterdir():
            match = pattern.fullmatch(path.name)
            if match and start <= date.fromisoformat(match[1]) <= end and usable(path):
                found.append((ric_dir.name, date.fromisoformat(match[1]), path))
    return sorted(found, key=lambda item: (item[0], item[1]))


def has_messages(path):
    """False for a daily file that holds only the CSV header (no outer message)."""
    with gzip.open(path, "rb") as source:
        source.readline()
        return bool(source.readline())


def package(mirror_root, data_root, period_start, period_end, base_package=None, daily_start=None,
            period=None):
    """Symlink the mirror's UTC days as one RAW package for ``[period_start, period_end)``.

    ``base_package`` is a purchased package whose ``merged-Data-part-*`` files come
    first, unchanged; daily files then start at ``daily_start`` (the day after the
    purchased package ends). The period name uses the RAW ``<start>_<end>``
    convention with an exclusive end; ``period`` overrides it, e.g. a month DB
    that so far holds only the first ready days.
    """
    if period_start >= period_end:
        raise ValueError("empty package period")
    period = period or f"{period_start}_{period_end}"
    target = Path(data_root) / (PACKAGE_PREFIX + period)
    if target.exists():
        raise FileExistsError(target)
    base_parts = sorted(Path(base_package).glob("merged-Data-part-*.csv.gz")) if base_package else []
    if base_package and not base_parts:
        raise ValueError(f"no parts in {base_package}")
    daily_start = daily_start or period_start
    items = local_inventory(mirror_root, daily_start, period_end - timedelta(days=1))
    if not items and not base_parts:
        raise ValueError(f"mirror has no files for {period}")
    building = target.with_name(target.name + ".building")
    building.mkdir(parents=True)
    listing, skipped = [], []
    for path in base_parts:
        part = len(listing)
        os.symlink(path.resolve(), building / f"merged-Data-part-{part:06d}.csv.gz")
        listing.append(dict(part=part, file=str(path.resolve()), bytes=path.stat().st_size))
    for ric, day, path in items:
        meta = read_sidecar(path)
        if meta["bytes"] < 65536 and not has_messages(path):
            skipped.append(dict(ric=ric, day=str(day), reason="header only"))
            continue
        part = len(listing)
        if part > 65535:
            raise ValueError("RAW part numbers are u16")
        os.symlink(path, building / f"merged-Data-part-{part:06d}.csv.gz")
        listing.append(dict(part=part, ric=ric, day=str(day), file=str(path), bytes=meta["bytes"],
                            sha256=meta["sha256"]))
    (building / "package.json").write_text(json.dumps(
        dict(period=period, base_package=str(base_package) if base_package else None,
             daily_source="LSEG DataMart stock_daily/raw", daily_start=str(daily_start),
             parts=listing, skipped=skipped), indent=1) + "\n")
    os.rename(building, target)
    return period, len(listing)


VENUES = {"O": "NASDAQ", "N": "NYSE", "P": "ARCA", "BAT": "BZX"}
DERIVED_SCHEMA = "usstock-raw-derived-v2"
COARSE_FREQUENCIES = ("5min", "15min", "1h", "1day")


def venue_of(ric):
    return VENUES[ric.rsplit(".", 1)[1]]


def calendar_sessions(calendar, start, end):
    """NYSE sessions ``{date: (open_ts, close_ts)}`` in ``[start, end]`` that have closed."""
    now = time.time()
    sessions = {}
    with open(calendar) as source:
        next(source)
        for line in source:
            day, open_ts, close_ts = line.strip().split(",")
            day = date.fromisoformat(day)
            if start <= day <= end and int(close_ts) <= now:
                sessions[day] = (int(open_ts), int(close_ts))
    return sessions


def list_rics(bin_dir, rocksdb):
    output = subprocess.run([str(Path(bin_dir) / "usstock_lseg_raw_correction_audit"), "--rocksdb-dir",
                             str(rocksdb), "--list-rics"], check=True, capture_output=True, text=True).stdout
    return [line for line in output.split() if line]


def publish_tree(staging, production):
    """Rename every file of ``staging`` into the same relative path under ``production``.

    Each rename is atomic; an existing published file is replaced (source revision).
    Size-threshold audit files that are hard links of the published ones are skipped.
    """
    moved = 0
    for path in sorted(p for p in Path(staging).rglob("*") if p.is_file()):
        if path.name.endswith((".lock", ".tmp")):
            continue
        target = Path(production) / path.relative_to(staging)
        if target.exists() and os.path.samefile(path, target):
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(path, target)
        moved += 1
    return moved


def export_period(config, rocksdb, size_reference, start, end, rics=None, log_dir=None, size_reference_only=False):
    """Export one period RocksDB for the closed sessions in ``[start, end]`` and publish it."""
    bin_dir, calendar = Path(config["bin_dir"]), config["calendar"]
    output_parent = Path(config["output_parent"])
    sessions = calendar_sessions(calendar, start, end)
    if not sessions:
        raise ValueError(f"no closed NYSE sessions in {start}..{end}")
    rics = rics or list_rics(bin_dir, rocksdb)
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    staging = output_parent / "_staging" / f"raw_export_{start}_{end}_{stamp}"
    backtest, baseline = staging / "backtest_1s_raw", staging / "baseline_data_1m_raw"
    backtest.mkdir(parents=True)
    baseline.mkdir()
    published_audit = output_parent / "baseline_data_1m_raw" / "_audit"
    if published_audit.is_dir():
        # Reuse cached previous-month thresholds; the exporter replaces files by rename.
        subprocess.run(["cp", "-al", str(published_audit), str(baseline / "_audit")], check=True)
    log_dir = Path(log_dir or staging / "logs")
    log_dir.mkdir(parents=True, exist_ok=True)
    excluded = missing_daily_sources(config, rics, sessions)
    ric_days = {ric: sorted(day for day in sessions if (ric, day) not in excluded) for ric in rics}
    common = ["--rocksdb-dir", str(rocksdb), "--calendar", calendar, "--stage-ll2-root",
              str(staging / "_stage_ll2_disabled"), "--raw-only",
              "--backtest-out-root", str(backtest), "--baseline-out-root", str(baseline)]
    if size_reference:
        common += ["--size-reference-rocksdb", str(size_reference)]
    if size_reference_only:
        common.append("--size-reference-only")
    exporter = str(bin_dir / "usstock_lseg_raw_export")

    def run_ric(ric):
        days = ric_days[ric]
        if not days:
            return ric
        days_file = staging / "sessions" / f"{ric}.txt"
        days_file.parent.mkdir(exist_ok=True)
        days_file.write_text("".join(f"{day}\n" for day in days))
        scope = ["--days-file", str(days_file), "--day", str(days[0]), "--ric", ric]
        with (log_dir / f"{ric}.log").open("a") as log:
            for extra in ([], ["--overwrite", "--derived-only"]):
                subprocess.run([exporter, *common, *scope, *extra], check=True, stdout=log,
                               stderr=subprocess.STDOUT, env={**os.environ, "POLARS_MAX_THREADS": "1"})
        return ric

    failures = []
    with ThreadPoolExecutor(max_workers=config.get("export_workers", 8)) as pool:
        futures = {pool.submit(run_ric, ric): ric for ric in rics}
        for future in as_completed(futures):
            try:
                logging.info("exported %s", future.result())
            except Exception as error:
                failures.append(futures[future])
                logging.error("export %s failed: %s", futures[future], error)
    if failures:
        raise RuntimeError(f"export failed for {failures}; staging kept at {staging}")
    missing = []
    for ric in rics:
        venue = venue_of(ric)
        for day in ric_days[ric]:
            label = day.strftime("%Y%m%d")
            manifest = baseline / "_raw_export_manifest" / venue / ric / f"{label}.json"
            paths = [backtest / venue / ric / f"{label}.parquet", baseline / venue / ric / f"{label}.parquet",
                     backtest / "_raw_export_manifest" / venue / ric / f"{label}.json", manifest]
            if not all(p.is_file() and p.stat().st_size for p in paths):
                missing.append((ric, label))
                continue
            meta = json.loads(manifest.read_text())
            if (meta.get("derived_schema") != DERIVED_SCHEMA or meta.get("raw_rocksdb") != str(rocksdb)
                    or meta.get("session_date") != str(day)):
                missing.append((ric, label))
    if missing:
        raise RuntimeError(f"{len(missing)} incomplete RIC-sessions, e.g. {missing[:5]}; staging kept at {staging}")
    moved = sum(publish_tree(staging / root, output_parent / root)
                for root in ("backtest_1s_raw", "baseline_data_1m_raw"))
    shutil.rmtree(staging)
    return dict(rocksdb=str(rocksdb), size_reference=str(size_reference) if size_reference else None,
                first_session=str(min(sessions)), last_session=str(max(sessions)), sessions=len(sessions),
                rics=len(rics), published_files=moved,
                not_exported=[dict(ric=ric, session=str(day)) for ric, day in sorted(excluded)])


def missing_daily_sources(config, rics, sessions):
    """RIC-sessions in the daily-file era without a usable mirrored file.

    They are not exported at all: an empty RocksDB day would otherwise publish a
    no-trade placeholder that looks like real data.
    """
    start = config.get("daily_source_start")
    days = [day for day in sessions if start and day >= date.fromisoformat(start)]
    if not days:
        return set()
    present = {(ric, day) for ric, day, _ in local_inventory(config["mirror_root"], min(days), max(days))}
    return {(ric, day) for ric in rics for day in days if (ric, day) not in present}


def corrupt_sources(mirror_root):
    """Mirrored files flagged as corrupt source gzip (kept until the vendor republishes)."""
    found = []
    for sidecar in Path(mirror_root).glob(f"*/*{SIDECAR}"):
        meta = json.loads(sidecar.read_text())
        if meta.get("gzip_ok") is False:
            found.append(sidecar.name[:-len(SIDECAR)])
    return sorted(found)


def coarse(config, start, end, rics=None):
    """Aggregate published RAW minutes in ``[start, end]`` into the coarse ``_raw`` families."""
    output_parent = Path(config["output_parent"])
    minute_root = output_parent / "baseline_data_1m_raw"
    sessions = calendar_sessions(config["calendar"], start, end)
    jobs = []
    for venue_dir in sorted(p for p in minute_root.iterdir() if p.is_dir() and not p.name.startswith("_")):
        for ric_dir in sorted(venue_dir.iterdir()):
            if rics and ric_dir.name not in rics:
                continue
            for day, (open_ts, close_ts) in sorted(sessions.items()):
                path = ric_dir / f"{day:%Y%m%d}.parquet"
                if path.is_file():
                    stat = path.stat()
                    jobs.append(dict(input=str(path), venue=venue_dir.name, ric=ric_dir.name,
                                     day=f"{day:%Y%m%d}", hfq=False, open_ts=open_ts, close_ts=close_ts,
                                     source_bytes=stat.st_size, source_mtime_ns=stat.st_mtime_ns))
    if not jobs:
        raise ValueError(f"no published RAW minutes in {start}..{end}")
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    staging = output_parent / "_staging" / f"raw_coarse_{start}_{end}_{stamp}"
    staging.mkdir(parents=True)
    (staging / "jobs.json").write_text(json.dumps(jobs))
    subprocess.run([str(Path(config["bin_dir"]) / "usstock_aggregate_baseline"), "--jobs", str(staging / "jobs.json"),
                    "--out-root", str(staging / "out"), "--workers", str(config.get("coarse_workers", 8)),
                    "--frequencies", ",".join(COARSE_FREQUENCIES), "--execute"],
                   check=True, env={**os.environ, "POLARS_MAX_THREADS": "1"})
    moved = 0
    for frequency in COARSE_FREQUENCIES:
        family = f"baseline_data_{frequency}_raw"
        for job in jobs:
            rel = Path(family) / job["venue"] / job["ric"] / f"{job['day']}.parquet"
            meta = Path(family) / "_bars" / job["venue"] / job["ric"] / f"{job['day']}.json.zst"
            if not (staging / "out" / rel).is_file() or not (staging / "out" / meta).is_file():
                raise RuntimeError(f"aggregator did not write {rel}; staging kept at {staging}")
        moved += publish_tree(staging / "out" / family, output_parent / family)
    shutil.rmtree(staging)
    return dict(first_session=str(min(sessions)), last_session=str(max(sessions)), minute_files=len(jobs),
                published_files=moved)


def month_period(month_start):
    """RAW period name of the natural month starting at ``month_start``."""
    next_month = (month_start.replace(day=28) + timedelta(days=4)).replace(day=1)
    return f"{month_start}_{next_month}", next_month


def run_logged(command, log_path, env=None):
    with Path(log_path).open("a") as log:
        log.write(f"$ {' '.join(map(str, command))}\n")
        log.flush()
        subprocess.run([str(c) for c in command], check=True, stdout=log, stderr=subprocess.STDOUT,
                       env={**os.environ, "RUST_LOG": "info", **(env or {})})


def build_period_db(config, period, log_path, final=None, verify=None):
    """Shard, partition and replay the package of ``period`` into its RocksDB.

    The new database is built under ``<rocksdb_root>/_building`` and replaces any
    published one (default ``<rocksdb_root>/<period>``) only after the replay and,
    when enabled, the full verifier succeed. Shards, parsed staging and the
    symlink package are removed afterwards.
    """
    bin_dir = Path(config["bin_dir"])
    package_dir = Path(config["package_root"]) / (PACKAGE_PREFIX + period)
    shard_dir = Path(config["shard_root"]) / (PACKAGE_PREFIX + period)
    parsed_dir = Path(config["parsed_root"]) / period
    rocksdb_root = Path(config["rocksdb_root"])
    final = Path(final) if final else rocksdb_root / period
    building = rocksdb_root / "_building" / period
    verify = config.get("verify_rocksdb", True) if verify is None else verify
    for stale in (shard_dir, shard_dir.with_name(shard_dir.name + ".building"), parsed_dir,
                  parsed_dir.with_suffix(".building"), building, Path(f"{building}.building")):
        if stale.exists():
            shutil.rmtree(stale)
    building.parent.mkdir(parents=True, exist_ok=True)
    work = Path(log_path).parent
    stage_toml = work / f"stage_{period}.toml"
    stage_toml.write_text(
        f'data_root = "{config["package_root"]}"\noutput_root = "{config["shard_root"]}"\n'
        f'periods = ["{period}"]\nworkers = {config.get("stage_workers", 16)}\n'
        f'rows_per_shard = 250000000\nzstd_level = 1\nprogress_every = 500000000\n')
    run_logged([bin_dir / "usstock_lseg_raw_replay", "--config", stage_toml], log_path)
    run_logged([bin_dir / "usstock_lseg_raw_partition", "--staging-dir", shard_dir, "--output-dir", parsed_dir,
                "--workers", config.get("stage_workers", 16)], log_path)
    replay_toml = work / f"replay_{period}.toml"
    replay_toml.write_text(
        f'period = "{period}"\nparsed_staging_dir = "{parsed_dir}"\nrocksdb_dir = "{building}"\n'
        f'progress_every = 1000000\nkeep_temporary_column_families = false\n'
        f'workers = {config.get("replay_workers", 32)}\ndirection_calendar = "{config["calendar"]}"\n')
    run_logged([bin_dir / "usstock_lseg_raw_rocksdb", "--config", replay_toml], log_path)
    if verify:
        # Independent full read-back of every record; replay itself already fails on
        # any message it cannot encode, so this is a second line of defence.
        run_logged([bin_dir / "usstock_lseg_raw_verify", "--rocksdb-dir", building], log_path)
    # Intermediates are deleted below, so prove every staged message reached the DB.
    counts = reconcile_counts(bin_dir, shard_dir, parsed_dir, building)
    with Path(log_path).open("a") as log:
        log.write(f"reconciled {json.dumps(counts)}\n")
    retired = rocksdb_root / "_retired" / f"{period}.{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    if final.exists():
        retired.parent.mkdir(parents=True, exist_ok=True)
        os.rename(final, retired)
    final.parent.mkdir(parents=True, exist_ok=True)
    os.rename(building, final)
    if retired.exists():
        shutil.rmtree(retired)
    lock = Path(f"{building}.lock")
    if lock.exists():
        lock.unlink()
    for done in (shard_dir, parsed_dir, package_dir):
        shutil.rmtree(done)
    return final


def reconcile_counts(bin_dir, shard_dir, parsed_dir, rocksdb):
    """Staged shard messages == parsed messages == the DB's recorded source_messages.

    Raises (leaving shards, parsed staging and the DB in place) on any mismatch,
    an incomplete status or deferred messages.
    """
    shards = json.loads((Path(shard_dir) / "manifest.json").read_text())
    staged = sum(shard["logical_messages"] for shard in shards["shards"])
    parsed = json.loads((Path(parsed_dir) / "parsed_manifest.json").read_text())["source_messages"]
    meta = json.loads(subprocess.run([str(Path(bin_dir) / "usstock_lseg_raw_verify"), "--rocksdb-dir", str(rocksdb),
                                      "--metadata-only"], check=True, capture_output=True, text=True).stdout)
    counts = dict(staged=staged, parsed=parsed, rocksdb=int(meta["source_messages"]), status=meta["status"],
                  deferred=int(meta["deferred_messages"]))
    if (not shards["complete"] or counts["status"] != "complete" or counts["deferred"]
            or not staged == parsed == counts["rocksdb"]):
        raise RuntimeError(f"RocksDB {rocksdb} does not hold every staged message: {counts}")
    return counts


def ready_days(mirror_root, rics, start, today, grace_days):
    """UTC days before ``today`` whose files are complete for every RIC.

    A day still missing some RICs is taken as-is once it is ``grace_days`` old,
    so one RIC the vendor never delivers cannot hold the whole service back.
    """
    by_day = {}
    for ric, day, _ in local_inventory(mirror_root, start, today - timedelta(days=1)):
        by_day.setdefault(day, set()).add(ric)
    ready, partial = [], {}
    for day, present in sorted(by_day.items()):
        missing = sorted(set(rics) - present)
        if not missing or day <= today - timedelta(days=grace_days):
            ready.append(day)
            if missing:
                partial[str(day)] = missing
    return ready, partial


def month_fingerprint(mirror_root, month_start, last_day):
    digest = hashlib.sha256()
    for ric, day, path in local_inventory(mirror_root, month_start, last_day):
        digest.update(f"{ric} {day} {read_sidecar(path)['sha256']}\n".encode())
    return digest.hexdigest()


def ensure_month_db(config, month, last_day, log_dir):
    """Return the RocksDB of ``month`` holding its mirrored days through ``last_day``.

    A marker under ``<rocksdb_root>/_sources`` records the source fingerprint of
    the published DB; it is rebuilt only when that fingerprint changes.
    """
    period, _ = month_period(month)
    fingerprint = month_fingerprint(config["mirror_root"], month, last_day)
    marker = Path(config["rocksdb_root"]) / "_sources" / f"{period}.json"
    final = Path(config["rocksdb_root"]) / period
    if final.exists() and marker.exists():
        recorded = json.loads(marker.read_text())
        if recorded.get("fingerprint") == fingerprint:
            return final, fingerprint, False
    log_path = Path(log_dir) / f"{period}.{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    package_dir = Path(config["package_root"]) / (PACKAGE_PREFIX + period)
    if package_dir.exists():
        shutil.rmtree(package_dir)
    package(config["mirror_root"], config["package_root"], month, last_day + timedelta(days=1), period=period)
    rocksdb = build_period_db(config, period, log_path)
    marker.parent.mkdir(parents=True, exist_ok=True)
    tmp = marker.with_suffix(".tmp")
    tmp.write_text(json.dumps(dict(period=period, fingerprint=fingerprint, last_day=str(last_day),
                                   built_utc=datetime.now(UTC).isoformat()), indent=1))
    os.replace(tmp, marker)
    return rocksdb, fingerprint, True


def daily_cycle(config, stop=None, report=None, after=None):
    """One RAW daily pass: mirror, then publish closed months and new sessions.

    Months before ``daily_first_month`` belong to manually built periods. A month
    whose every UTC day is ready gets one RocksDB and a final whole-month export;
    sessions of the still-open month are exported provisionally from small
    two-day DBs. The previous month's DB (or ``first_size_reference``) supplies
    the size thresholds either way. ``after(config, report=...)`` runs under the
    same writer lock once the baselines are published (the RAW HFQ update).
    """
    report = report or (lambda **_: None)
    runtime = Path(config["runtime_root"])
    runtime.mkdir(parents=True, exist_ok=True)
    with writer_lock(config):
        state = _daily_cycle(config, runtime, stop, report)
        if after is not None and not (stop is not None and stop.is_set()):
            after(config, report=report)
        return state


@contextmanager
def writer_lock(config):
    """One RAW writer at a time: the service cycle and every manual command share it."""
    runtime = Path(config["runtime_root"])
    runtime.mkdir(parents=True, exist_ok=True)
    with (runtime / ".writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def discard_stale_staging(config):
    """Remove export/aggregation staging left by an interrupted writer (lock held)."""
    staging = Path(config["output_parent"]) / "_staging"
    for stale in staging.glob("raw_export_*") if staging.is_dir() else []:
        shutil.rmtree(stale)
    for stale in staging.glob("raw_hfq_*") if staging.is_dir() else []:
        shutil.rmtree(stale)
    for stale in staging.glob("raw_coarse_*") if staging.is_dir() else []:
        shutil.rmtree(stale)
    for part in Path(config["mirror_root"]).glob("*/.part-*"):
        part.unlink()


def save_state(state_path, state):
    tmp = state_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=1))
    os.replace(tmp, state_path)


def previous_month_db(config, month):
    """Monthly RocksDB that supplies ``month``'s size thresholds, or None if not built yet."""
    previous = (month - timedelta(days=1)).replace(day=1)
    if previous < date.fromisoformat(config["daily_first_month"]):
        return Path(config["first_size_reference"])
    path = Path(config["rocksdb_root"]) / month_period(previous)[0]
    return path if path.exists() else None


def publish_closed_month(config, month, log_dir, report):
    """Build the whole month's RocksDB and (re-)export every session from it: the final version."""
    period, next_month = month_period(month)
    month_end = next_month - timedelta(days=1)
    reference = previous_month_db(config, month)
    if reference is None:
        raise RuntimeError(f"size reference for {period} is not built")
    report(state="building_month", period=period)
    rocksdb, fingerprint, _ = ensure_month_db(config, month, month_end, log_dir)
    report(state="exporting_month", period=period)
    exported = export_period(config, rocksdb, reference, month, month_end, log_dir=log_dir / period)
    report(state="aggregating_month", period=period)
    aggregated = coarse(config, month, month_end)
    return dict(final=True, final_fingerprint=fingerprint, last_ready_day=str(month_end), exported=exported,
                aggregated=aggregated, finished_utc=datetime.now(UTC).isoformat())


def publish_day(config, day, reference, log_dir, report):
    """Provisional export of one session from a small DB of UTC days ``day-1`` and ``day``.

    The previous UTC day is included because the session's opening book looks back
    up to 24 hours. Size thresholds come only from the previous month's DB.
    """
    period = f"{day - timedelta(days=1)}_{day + timedelta(days=1)}"
    package_dir = Path(config["package_root"]) / (PACKAGE_PREFIX + period)
    if package_dir.exists():
        shutil.rmtree(package_dir)
    package(config["mirror_root"], config["package_root"], day - timedelta(days=1), day + timedelta(days=1),
            period=period)
    final = Path(config["rocksdb_root"]) / "_daily" / period
    report(state="building_day", session=str(day))
    log_path = log_dir / f"day_{day}.{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.log"
    build_period_db(config, period, log_path, final=final, verify=False)
    try:
        report(state="exporting_day", session=str(day))
        exported = export_period(config, final, reference, day, day, log_dir=log_dir / f"day_{day}",
                                 size_reference_only=True)
        report(state="aggregating_day", session=str(day))
        coarse(config, day, day)
    finally:
        shutil.rmtree(final)
    return exported


def _daily_cycle(config, runtime, stop, report):
    """Closed months: one monthly DB, whole month exported (final). Open month:
    one small DB per new session, exported provisionally until the month closes."""
    discard_stale_staging(config)
    state_path = runtime / "state.json"
    state = json.loads(state_path.read_text()) if state_path.exists() else {"months": {}}
    report(state="mirroring")
    first_month = date.fromisoformat(config["daily_first_month"])
    result = mirror(config["source_root"], config["mirror_root"], first_month, None,
                    config.get("download_workers", 4))
    today = datetime.now(UTC).date()
    days, partial = ready_days(config["mirror_root"], result["rics"], first_month, today,
                               config.get("grace_days", 3))
    ready = set(days)
    log_dir = runtime / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    waiting = None
    for month in sorted({day.replace(day=1) for day in days}):
        if stop is not None and stop.is_set():
            break
        period, next_month = month_period(month)
        entry = state["months"].get(period, {})
        month_days = [month + timedelta(days=k) for k in range((next_month - month).days)]
        if all(day in ready for day in month_days):
            fingerprint = month_fingerprint(config["mirror_root"], month, next_month - timedelta(days=1))
            if entry.get("final") and entry.get("final_fingerprint") == fingerprint:
                continue
            if previous_month_db(config, month) is None:
                waiting = f"{period} waits for the previous month's DB"
                break
            state["months"][period] = publish_closed_month(config, month, log_dir, report)
            save_state(state_path, state)
            continue
        reference = previous_month_db(config, month)
        if reference is None:
            waiting = f"{period} waits for the previous month's DB"
            break
        sessions = calendar_sessions(config["calendar"], month, max(day for day in days if day < next_month))
        for day in sorted(session for session in sessions if session in ready):
            if stop is not None and stop.is_set():
                break
            fingerprint = month_fingerprint(config["mirror_root"], day - timedelta(days=1), day)
            if entry.get("days", {}).get(str(day)) == fingerprint:
                continue
            publish_day(config, day, reference, log_dir, report)
            entry.setdefault("days", {})[str(day)] = fingerprint
            entry["last_ready_day"] = str(day)
            state["months"][period] = entry
            save_state(state_path, state)
    published = [m["last_ready_day"] for m in state["months"].values() if m.get("last_ready_day")]
    report(state="idle" if not waiting else "waiting", waiting=waiting,
           latest_ready_day=str(days[-1]) if days else None,
           latest_published_day=max(published, default=None), partial_days=partial,
           corrupt_sources=corrupt_sources(config["mirror_root"]), mirror_failures=result["failures"][:10])
    return state


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path,
                        help="config/market_replay.toml (default: $MARKET_REPLAY_CONFIG)")
    commands = parser.add_subparsers(dest="command", required=True)
    mirror_cmd = commands.add_parser("mirror")
    mirror_cmd.add_argument("--start", type=date.fromisoformat)
    mirror_cmd.add_argument("--end", type=date.fromisoformat)
    package_cmd = commands.add_parser("package")
    package_cmd.add_argument("--start", type=date.fromisoformat, required=True)
    package_cmd.add_argument("--end-exclusive", type=date.fromisoformat, required=True)
    package_cmd.add_argument("--base-package", type=Path)
    package_cmd.add_argument("--daily-start", type=date.fromisoformat)
    export_cmd = commands.add_parser("export")
    export_cmd.add_argument("--rocksdb", type=Path, required=True)
    export_cmd.add_argument("--size-reference", type=Path)
    export_cmd.add_argument("--start", type=date.fromisoformat, required=True)
    export_cmd.add_argument("--end", type=date.fromisoformat, required=True)
    export_cmd.add_argument("--ric", action="append")
    export_cmd.add_argument("--log-dir", type=Path)
    coarse_cmd = commands.add_parser("coarse")
    coarse_cmd.add_argument("--start", type=date.fromisoformat, required=True)
    coarse_cmd.add_argument("--end", type=date.fromisoformat, required=True)
    coarse_cmd.add_argument("--ric", action="append")
    build_cmd = commands.add_parser("build-month")
    build_cmd.add_argument("--month", type=date.fromisoformat, required=True)
    build_cmd.add_argument("--last-day", type=date.fromisoformat, required=True)
    commands.add_parser("daily")
    args = parser.parse_args()
    config = mr_config.usstock_raw(mr_config.load(args.config))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.command == "daily":
            state = daily_cycle(config, report=lambda **kw: logging.info("raw daily %s", kw))
            print(json.dumps(state, indent=1))
            return 0
        with writer_lock(config):
            return run_command(args, config)
    except BlockingIOError:
        parser.error("another RAW writer (service cycle or manual command) is running")


def run_command(args, config):
    if args.command == "mirror":
        result = mirror(config["source_root"], config["mirror_root"], args.start, args.end,
                        config.get("download_workers", 4))
        print(json.dumps(dict(listed=result["listed"], changed=len(result["changed"]),
                              failures=result["failures"]), indent=1))
        return 1 if result["failures"] else 0
    if args.command == "export":
        print(json.dumps(export_period(config, args.rocksdb, args.size_reference, args.start, args.end,
                                       args.ric, args.log_dir), indent=1))
        return 0
    if args.command == "build-month":
        rocksdb, fingerprint, built = ensure_month_db(config, args.month, args.last_day,
                                                      Path(config["runtime_root"]) / "logs")
        print(json.dumps(dict(rocksdb=str(rocksdb), fingerprint=fingerprint, built=built)))
        return 0
    if args.command == "coarse":
        print(json.dumps(coarse(config, args.start, args.end, args.ric), indent=1))
        return 0
    period, parts = package(config["mirror_root"], config["package_root"], args.start, args.end_exclusive,
                            args.base_package, args.daily_start)
    print(json.dumps(dict(period=period, parts=parts)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
