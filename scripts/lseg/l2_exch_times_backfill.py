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
ap.add_argument("--plan", action="store_true", help="print the units and exit")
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


def stream_units():
    """(id, kind, remote) of every stream database in the source registry, newest first."""
    con = sqlite3.connect("file:%s?mode=ro&immutable=1" % SOURCES, uri=True)
    rows = con.execute("select unit, kind, remote_source, database from washed_units where kind != 'daily'").fetchall()
    units = []
    for unit, kind, remote, dbpath in rows:
        uid = os.path.basename(dbpath)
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


# ------------------------------------------------------------------ main loop
units = [("daily:%s" % m, "daily", None) for m in ("2026-11", "2026-10", "2026-09", "2026-08", "2026-07", "2026-06")]
units += stream_units()
if a.only:
    want = set(a.only.split(","))
    units = [u for u in units if u[0] in want]
units = [u for u in units if not os.path.exists(os.path.join(a.rt, "done", u[0].replace(":", "_") + ".json"))]
if a.plan:
    for u in units:
        print(u[0], u[1])
    sys.exit(0)

log("start: %d units, bin %s" % (len(units), a.bin))
nxt = {}


def prefetch(i):
    try:
        nxt[i] = ("ok", prepare(units[i]))
    except Exception as e:
        nxt[i] = ("error", repr(e))


th = threading.Thread(target=prefetch, args=(0,)) if units else None
if th:
    th.start()
for i, unit in enumerate(units):
    uid = unit[0]
    th.join()
    st, prep = nxt.pop(i)
    th = None
    if i + 1 < len(units):
        th = threading.Thread(target=prefetch, args=(i + 1,))
        th.start()
    if st != "ok":
        res = {"status": "source_error", "error": prep}
    else:
        log("%s: running (%s)" % (uid, json.dumps({k: (len(v) if isinstance(v, list) else v) for k, v in prep.items()})))
        res = run(unit, prep)
        shutil.rmtree(prep["dir"], ignore_errors=True)
    res["unit"] = uid
    res["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    log("%s: %s" % (uid, json.dumps({k: v for k, v in res.items() if k != "without_times"})))
    if res["status"] in ("ok", "nothing_to_do"):
        with open(os.path.join(a.rt, "done", uid.replace(":", "_") + ".json"), "w") as f:
            json.dump(res, f, indent=1)
    else:
        with open(os.path.join(a.rt, "logs", uid.replace(":", "_") + ".result.json"), "w") as f:
            json.dump(res, f, indent=1)
if th:
    th.join()
log("end")
