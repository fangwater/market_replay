#!/usr/bin/env python3
"""One-off: add the exchange times (docs/lseg/l2_trade_attribution.md) to every L2 database washed
before 2026-12-19, with `lseg_l2_slice backfill --exch-times` (times only, every row checked against
the stored book; the book keys are not touched).

usage: l2_exch_times_backfill.py --bin <copy of lseg_l2_slice> [--only unit,unit] [--plan]

Units, newest first: the daily files by month (`daily:YYYY-MM`, only the product-days whose book has no
times yet), then the stream databases `_stream/<id>` (Normalized year packages, supplements, Raw
segments). Sources are fetched again from the remote archive (read-only GET, no proxy, size checked
against Content-Length) into a staging directory on NVMe and deleted after the unit; the next unit's
sources download while the current one runs. Raw units are cut again with rawll2_segments.py for the
RICs that have a book in that database. A unit that fails is recorded and the run goes on.
Results: <rt>/done/<unit>.json (one per finished unit), logs in <rt>/logs, the run log <rt>/driver.log.
"""
import argparse, json, os, re, shutil, sqlite3, subprocess, sys, threading, time, urllib.request
from datetime import date, timedelta

BASE = "http://10.61.20.12/public/users/u158/public/lseg_data"
DB_ROOT = "/mnt/hdd-raid5-72t/fanghaizhou/lseg_data/l2_db"
RT = "/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/runtime/l2_exch_times"
SOURCES = "/mnt/nfs/30.100_cta_data/lseg/meta/l2_sources.sqlite"
REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

ap = argparse.ArgumentParser()
ap.add_argument("--bin", required=True)
ap.add_argument("--db-root", default=DB_ROOT)
ap.add_argument("--rt", default=RT)
ap.add_argument("--only", help="comma list of unit ids (default: all)")
ap.add_argument("--workers", type=int, default=8)
ap.add_argument("--producers", type=int, default=4)
ap.add_argument("--plan", action="store_true", help="print the units (and batches) and exit")
ap.add_argument("--from-year", type=int, default=0,
                help="only stream units of this year or later (2026-12-21: the user left 2010-2019 out)")
ap.add_argument("--batch-units", type=int, default=4,
                help="stream units run together in one backfill call (one decompressing producer each)")
ap.add_argument("--batch-gb", type=float, default=1800, help="source bytes of one batch at most (staging)")
a = ap.parse_args()
STAGE = os.path.join(a.rt, "staging")
for d in ("done", "logs", "staging"):
    os.makedirs(os.path.join(a.rt, d), exist_ok=True)


def log(msg):
    line = "%s %s" % (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), msg)
    with open(os.path.join(a.rt, "driver.log"), "a") as f:
        f.write(line + "\n")
    print(line, flush=True)


def listing(url):
    html = OPENER.open(url, timeout=120).read().decode()
    return sorted(set(re.findall(r'href="([^"?/][^"]*)"', html)))


def head_len(url):
    r = OPENER.open(urllib.request.Request(url, method="HEAD"), timeout=120)
    return int(r.headers["Content-Length"])


def fetch(url, out):
    """Downloads `url` to `out` (size checked); an existing complete file is kept."""
    n = head_len(url)
    if os.path.exists(out) and os.path.getsize(out) == n:
        return n
    os.makedirs(os.path.dirname(out), exist_ok=True)
    for attempt in range(3):
        r = subprocess.run(["curl", "-sS", "--noproxy", "*", "--fail", "--max-time", "21600", "-o", out + ".partial", url])
        if r.returncode == 0 and os.path.getsize(out + ".partial") == n:
            os.rename(out + ".partial", out)
            return n
        time.sleep(30 * (attempt + 1))
    raise RuntimeError("download failed: %s" % url)


def status(first, last):
    """{day: [products with a book but no times]} of the day databases."""
    r = subprocess.run([a.bin, "exch-times-status", "--db-root", a.db_root, "--from", first, "--to", last],
                       capture_output=True, text=True, check=True)
    return {d["day"]: d["without_times"] for d in map(json.loads, r.stdout.splitlines())}


# ------------------------------------------------------------------ units
def month_days(ym):
    y, m = map(int, ym.split("-"))
    d = date(y, m, 1)
    out = []
    while d.month == m:
        out.append(d.isoformat())
        d += timedelta(days=1)
    return out


SIZE = {}


def stream_units():
    """(id, kind, remote) of every stream database in the source registry, newest first."""
    con = sqlite3.connect("file:%s?mode=ro&immutable=1" % SOURCES, uri=True)
    rows = con.execute("select unit, kind, remote_source, database, input_gz_bytes from washed_units where kind != 'daily'").fetchall()
    units = []
    for unit, kind, remote, dbpath, gz in rows:
        uid = os.path.basename(dbpath)
        SIZE[uid] = gz or 0
        year = int(re.search(r"(20\d\d)", uid).group(1))
        units.append((year, uid, kind, remote))
    # newest year first; inside a year: main package, supplements, Raw
    order = {"package": 0, "supplement": 1, "raw_segments": 2}
    units.sort(key=lambda u: (-u[0], order.get(u[2], 9), u[1]))
    return [(uid, kind, remote) for _, uid, kind, remote in units]


def normalized_dir(uid):
    if uid == "p2026h1":
        return "%s/future/normalisedLL2/shanghai_evolution_futures_market_depth_ric_list_0_ll2_2026-01-01_2026-06-01/" % BASE
    if uid == "s2025":
        return "%s/future/normalisedLL2/shanghai_evolution_market_depth_ric_list_0_ll2_2025-01-01_2026-01-01/" % BASE
    y = int(uid[1:])
    return "%s/future/normalisedLL2/shanghai_evolution_futures_market_depth_ric_list_0_ll2_%d-01-01_%d-01-01/" % (BASE, y, y + 1)


def raw_dir(uid):
    y = int(re.search(r"(20\d\d)", uid).group(1))
    end = "2026-06-01" if y == 2026 else "%d-01-01" % (y + 1)
    return "%s/future/rawLL2/shanghai_evolution_futures_raw_market_depth_ric_list_0_rl2_%d-01-01_%s/" % (BASE, y, end)


def data_files(names):
    parts = [n for n in names if re.fullmatch(r"merged-Data-part-\d+\.csv\.gz", n)]
    return parts or [n for n in names if n == "merged-Data.csv.gz"]


def supplement_url(remote):
    """The registry's URL, or (when it is gone) the job directory of the same package and start day:
    sf2026 is registered as ..._2026-01-01_2027-01-01 but lies in ..._2026-01-01_2026-05-30."""
    try:
        head_len(remote)
        return remote
    except Exception:
        job = remote.rstrip("/").split("/")[-2]
        parent = remote[: remote.index(job)]
        stem = re.match(r"(.*_\d{4}-\d{2}-\d{2})_\d{4}-\d{2}-\d{2}$", job).group(1)
        cands = [d.rstrip("/") for d in listing(parent) if d.rstrip("/").startswith(stem + "_")]
        if len(cands) != 1:
            raise RuntimeError("no unique job directory for %s: %s" % (remote, cands))
        return parent + cands[0] + "/" + remote.rstrip("/").split("/")[-1]


# ------------------------------------------------------------------ preparing a unit's sources
def prepare(unit):
    """Downloads the sources of `unit` into its staging dir; returns what `run` needs."""
    uid, kind, remote = unit
    sd = os.path.join(STAGE, uid.replace(":", "_"))
    if kind == "daily":
        days = month_days(uid.split(":")[1])
        todo = status(days[0], days[-1])
        n = 0
        for day, prods in sorted(todo.items()):
            for p in prods:
                name = "%s_%s_normll2.csv.gz" % (p, day)
                out = os.path.join(sd, p, name)
                try:
                    fetch("%s/future_daily/normalisedLL2/%s/%s" % (BASE, p, name), out)
                    n += 1
                except Exception as e:  # recorded: the unit stays without times, the status shows it
                    log("%s: %s not fetched: %s" % (uid, name, e))
        # the wash skips files younger than 10 minutes (still downloading); these are complete
        subprocess.run(["find", sd, "-name", "*.csv.gz", "-exec", "touch", "-d", "-20 min", "{}", "+"], check=False)
        need = sorted(d for d, prods in todo.items() if prods)
        return {"dir": sd, "days": [need[0], need[-1]] if need else None, "files": n}
    if kind in ("package", "supplement"):
        if kind == "package":
            base = normalized_dir(uid)
            urls = [base + f for f in data_files(listing(base))]
        else:
            urls = [supplement_url(remote)]
        files = []
        for u in urls:
            out = os.path.join(sd, os.path.basename(u))
            fetch(u, out)
            files.append(out)
        return {"dir": sd, "parts": files}
    if kind == "raw_segments":
        os.makedirs(sd, exist_ok=True)
        wanted = os.path.join(sd, "wanted.txt")
        with open(wanted, "w") as f:
            subprocess.run([a.bin, "exch-times-status", "--db-root", a.db_root, "--to", "2026-06-01",
                            "--list-rics", uid], stdout=f, check=True)
        if not os.path.exists(os.path.join(sd, "segments.json")):
            with open(os.path.join(a.rt, "logs", uid + ".segments.err"), "w") as err:
                subprocess.run([sys.executable, "-I", os.path.join(REPO, "scripts/lseg/rawll2_segments.py"),
                                "--source", raw_dir(uid), "--wanted", wanted, "--out", sd], stderr=err, check=True)
        seg = json.load(open(os.path.join(sd, "segments.json")))
        return {"dir": sd, "parts": [s["file"] for s in seg["segments"]], "wanted": wanted}
    raise ValueError(kind)


def run(unit, prep):
    uid, kind, _ = unit
    lg = os.path.join(a.rt, "logs", uid.replace(":", "_"))
    cmd = ["nice", "-n", "10", a.bin, "backfill", "--exch-times", "--db-root", a.db_root,
           "--workers", str(a.workers), "--producers", str(a.producers),
           "--progress", lg + ".progress.json", "--gaps", lg + ".gaps.json"]
    if kind == "daily":
        if not prep["days"]:
            return {"status": "nothing_to_do"}
        cmd += ["--packages", "none", "--raw-root", prep["dir"],
                "--daily-start", prep["days"][0], "--daily-end", prep["days"][1]]
    else:
        cmd += ["--no-daily", "--stream", "%s=%s" % (uid, ",".join(prep["parts"]))]
        if kind == "raw_segments":
            cmd += ["--raw-ll2-rics", prep["wanted"], "--raw-ll2-segments"]
    t0 = time.time()
    with open(lg + ".log", "w") as out, open(lg + ".err", "w") as err:
        rc = subprocess.run(cmd, stdout=out, stderr=err).returncode
    summary = None
    for line in open(lg + ".log"):
        if '"summary":true' in line.replace(" ", ""):
            summary = json.loads(line)
    res = {"status": "ok" if rc == 0 else "failed", "exit": rc, "seconds": round(time.time() - t0),
           "summary": summary}
    if kind == "daily":
        days = month_days(uid.split(":")[1])
        left = {d: p for d, p in status(days[0], days[-1]).items() if p}
        res["product_days_without_times"] = sum(len(p) for p in left.values())
        res["without_times"] = left
    return res


def run_batch(batch, preps):
    """Stream units of one kind together: one backfill call, one producer per unit (the units'
    sources decompress in parallel; the fixed pool of --workers threads is shared). Per-unit
    results come from the unit lines of the backfill log."""
    ids = [u[0] for u in batch]
    lg = os.path.join(a.rt, "logs", "batch_" + "+".join(ids))[:240]
    cmd = ["nice", "-n", "10", a.bin, "backfill", "--exch-times", "--db-root", a.db_root, "--no-daily",
           "--workers", str(a.workers), "--producers", str(min(len(batch), a.workers)),
           "--progress", lg + ".progress.json", "--gaps", lg + ".gaps.json"]
    for u, prep in zip(batch, preps):
        cmd += ["--stream", "%s=%s" % (u[0], ",".join(prep["parts"]))]
    if batch[0][1] == "raw_segments":
        # times-only: every unit takes the RICs with a book in its own database; the file only
        # switches on Raw mode
        cmd += ["--raw-ll2-rics", preps[0]["wanted"], "--raw-ll2-segments"]
    t0 = time.time()
    with open(lg + ".log", "w") as out, open(lg + ".err", "w") as err:
        rc = subprocess.run(cmd, stdout=out, stderr=err).returncode
    lines = {}
    for line in open(lg + ".log"):
        try:
            v = json.loads(line)
        except ValueError:
            continue
        if isinstance(v, dict) and v.get("unit") in ids:
            lines[v["unit"]] = v
    out = {}
    for uid in ids:
        v = lines.get(uid)
        ok = v is not None and v.get("status") in ("times_added", "kept_existing")
        out[uid] = {"status": "ok" if ok else "failed", "exit": rc, "seconds": round(time.time() - t0),
                    "batch": ids, "unit_result": v}
    return out


def staged_bytes(u):
    d = os.path.join(STAGE, u[0].replace(":", "_"))
    if not os.path.isdir(d):
        return 0
    return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(d) for f in fs)


def batches_of(units):
    """Daily units alone. Stream units of one kind (Raw or Normalized, they need different flags)
    are packed largest first into batches of at most --batch-units and --batch-gb (first fit
    decreasing), so the big year packages of a batch run side by side instead of one of them
    reading alone at the end (a year package is one stream with one decompressing thread). Batches
    whose sources are already staged run first, then the bigger ones."""
    out = [[u] for u in units if u[1] == "daily"]
    cap = a.batch_gb * 1e9
    for kind in ("norm", "raw"):
        members = [u for u in units if u[1] != "daily" and ("raw" if u[1] == "raw_segments" else "norm") == kind]
        members.sort(key=lambda u: -SIZE.get(u[0], 0))
        bins = []
        for u in members:
            size = SIZE.get(u[0], 0)
            for b in bins:
                if len(b) < a.batch_units and sum(SIZE.get(x[0], 0) for x in b) + size <= cap:
                    b.append(u)
                    break
            else:
                bins.append([u])
        out.extend(bins)
    staged = {u[0]: staged_bytes(u) for b in out for u in b}
    out.sort(key=lambda b: (-sum(staged[u[0]] for u in b), -sum(SIZE.get(u[0], 0) for u in b)))
    return out


def free_bytes():
    st = os.statvfs(STAGE)
    return st.f_bavail * st.f_frsize


# ------------------------------------------------------------------ main loop
units = [("daily:%s" % m, "daily", None) for m in ("2026-11", "2026-10", "2026-09", "2026-08", "2026-07", "2026-06")]
units += stream_units()
if a.from_year:
    units = [u for u in units if u[1] == "daily" or int(re.search(r"(20\d\d)", u[0]).group(1)) >= a.from_year]
if a.only:
    want = set(a.only.split(","))
    units = [u for u in units if u[0] in want]
units = [u for u in units if not os.path.exists(os.path.join(a.rt, "done", u[0].replace(":", "_") + ".json"))]
if not a.plan and any(u[1] != "daily" for u in units):
    # units finished by an interrupted batch have their time marker but no done file yet
    r = subprocess.run([a.bin, "exch-times-status", "--db-root", a.db_root, "--from", "2026-06-01", "--to", "2026-06-01",
                        "--streams"], capture_output=True, text=True, check=True)
    timed = {d["stream"] for d in map(json.loads, (l for l in r.stdout.splitlines() if l.startswith("{")))
             if "stream" in d and d["times"]}
    for u in units:
        if u[1] != "daily" and u[0] in timed:
            with open(os.path.join(a.rt, "done", u[0] + ".json"), "w") as f:
                json.dump({"status": "ok", "unit": u[0], "note": "time marker present (finished in an interrupted batch)",
                           "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, f, indent=1)
            shutil.rmtree(os.path.join(STAGE, u[0]), ignore_errors=True)
            print("already done:", u[0], flush=True)
    units = [u for u in units if u[1] == "daily" or u[0] not in timed]
batches = batches_of(units)
if a.plan:
    for b in batches:
        print(" ".join(u[0] for u in b), "%.0f GB" % (sum(SIZE.get(u[0], 0) for u in b) / 1e9))
    sys.exit(0)

log("start: %d units in %d batches, bin %s" % (len(units), len(batches), a.bin))
nxt = {}


def prefetch(i):
    # download only when the batch fits next to what is staged, with a margin for the other users
    need = sum(max(SIZE.get(u[0], 0) - staged_bytes(u), 0) for u in batches[i])
    while free_bytes() < need + 300e9 and running.is_set():
        time.sleep(60)
    res = []
    for u in batches[i]:
        try:
            res.append(("ok", prepare(u)))
        except Exception as e:
            res.append(("error", repr(e)))
    nxt[i] = res


def record(uid, res):
    res["unit"] = uid
    res["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    log("%s: %s" % (uid, json.dumps({k: v for k, v in res.items() if k != "without_times"})))
    name = uid.replace(":", "_") + ".json"
    if res["status"] in ("ok", "nothing_to_do"):
        with open(os.path.join(a.rt, "done", name), "w") as f:
            json.dump(res, f, indent=1)
    else:
        with open(os.path.join(a.rt, "logs", uid.replace(":", "_") + ".result.json"), "w") as f:
            json.dump(res, f, indent=1)


running = threading.Event()
th = threading.Thread(target=prefetch, args=(0,)) if batches else None
if th:
    th.start()
for i, batch in enumerate(batches):
    th.join()
    got = nxt.pop(i)
    th = None
    running.set()
    if i + 1 < len(batches):
        th = threading.Thread(target=prefetch, args=(i + 1,))
        th.start()
    ready = [(u, prep) for u, (st, prep) in zip(batch, got) if st == "ok"]
    for u, (st, prep) in zip(batch, got):
        if st != "ok":
            record(u[0], {"status": "source_error", "error": prep})
    if not ready:
        continue
    log("batch %d/%d: running %s" % (i + 1, len(batches), " ".join(u[0] for u, _ in ready)))
    if ready[0][0][1] == "daily":
        u, prep = ready[0]
        record(u[0], run(u, prep))
    else:
        for uid, res in run_batch([u for u, _ in ready], [p for _, p in ready]).items():
            record(uid, res)
    for _, prep in ready:
        shutil.rmtree(prep["dir"], ignore_errors=True)
    running.clear()
if th:
    th.join()
log("end")
