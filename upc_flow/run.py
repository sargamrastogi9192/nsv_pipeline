"""UPC list -> bronze -> silver -> images -> gold, from the NSV downloads. Never writes to the database.

    python -m upc_flow --upcs upc_flow/upcs.csv            # the UPCs in the list (phase / cycle / zone optional)
    python -m upc_flow --upc N/01002/01001/GJ --upc ...     # or on the command line
    python -m upc_flow --upcs upcs.csv --dry-run            # only show the surveys found in the downloads
    python -m upc_flow --upcs upcs.csv --skip images        # without the image upload
    python -m upc_flow --upcs tracker.xlsx --zone A --limit 1   # the NSV tracker sheet; first survey only

1. Surveys: every Zone / Phase / Cycle folder of the downloads (RAW_S3_ROOT of .env, or --raw-root) that holds the
   UPC, kept when the list gives phase / cycle / zone and they match.
2. Per survey: run.py --scheduled --no-write --only <stage> for bronze, silver, images, gold (bronze / silver in the
   usual Bronze/ and Silver/ folders of .env). A warning (data quality) is noted and the next stage runs; a failure
   stops that survey (the others go on).
3. Gold of each survey in its own folder (UPC_FLOW_GOLD_ROOT, default s3://dhms-new-stgae/DHMS/NSV/Gold/
   Processed_surveys): <root>/Zone=<z>/Phase=<p>/Cycle=<c>/UPC=<upc>/<table>.csv + year=/month=/day=/ history.
   Gold/Latest - what push_gold reads - is never touched. survey_id = wfm_survey_schedule.id of the same upc + phase +
   cycle with current_status 'Survey Final Approved' only; a survey without one gets the survey_id placeholder
   <UPC>_P<phase>_C<cycle>_<hash> (same on every run, so a re-run overwrites it).
4. Status file (UPC_FLOW_STATUS_FILE, default logs/nsv_status.csv), one row per survey, kept across runs (a re-run of
   the same survey updates its row, a new survey is added):
       zone, phase, cycle, upc, bronze_status, silver_status, image_status, gold_status
   running = started and not finished (stays so when the run is killed) | completed = finished (a passed
   data-quality warning counts as finished) | failed = the stage failed | failed (DQ) = silver's check against D2
   failed (silver not saved, gold not run) | failed (row drop) = gold dropped rows of the survey (no upc_id /
   survey_id / survey_source_id) | failed (no rows) = gold made no row for it | incomplete = not reached (an earlier
   stage failed) | not found = the UPC is not in the downloads | skipped = left out with --skip.
push_silver / push_gold are never run. Result: logs/upc_flow/<time>/results.csv (+ surveys.csv, the run logs).
"""
import argparse
import csv
import os
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN_PY = Path(os.getenv("UPC_FLOW_RUN_PY") or ROOT / "run.py")     # tests point this to a fake run.py
SURVEY_STAGES = ["bronze", "silver", "images"]
GOLD_ROOT_DEFAULT = "s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys"
STATUS_COLUMNS = ["zone", "phase", "cycle", "upc", "bronze_status", "silver_status", "image_status", "gold_status"]
STAGE_COLUMNS = ["bronze_status", "silver_status", "image_status", "gold_status"]
STAGE_COLUMN = {"bronze": "bronze_status", "silver": "silver_status", "images": "image_status", "gold": "gold_status"}
RUNNING, COMPLETED, INCOMPLETE, NOT_FOUND, SKIPPED = "running", "completed", "incomplete", "not found", "skipped"
FAILED, FAILED_DQ, FAILED_ROW_DROP, FAILED_NO_ROWS = "failed", "failed (DQ)", "failed (row drop)", "failed (no rows)"
ZONE = re.compile(r"^zone[\s_\-]*([A-Za-z])$", re.IGNORECASE)      # same folder rules as bronze/run_download.py
PHASE = re.compile(r"^phase[\s_\-]*(\d+)$", re.IGNORECASE)
CYCLE = re.compile(r"^cycle[\s_\-]*(\d+)$", re.IGNORECASE)


def log(text=""):
    print(f"{datetime.now():%Y-%m-%d %H:%M:%S} {text}" if text else "", flush=True)


def upc_key(text):
    """'N/01002/01001/GJ', 'N_01002_01001_GJ', 'n-01002-01001-gj' -> 'N/01002/01001/GJ'"""
    return re.sub(r"[/_\-\s]+", "/", str(text or "").strip()).upper()


# --- the list -------------------------------------------------------------------------------------------------

UPC_RE = re.compile(r"N[/_\-\s]*\d{5}[/_\-\s]*\d{5}[/_\-\s]*[A-Za-z]{2}", re.IGNORECASE)


def clean_upc(value):
    """A UPC found anywhere in a cell ('N/02001/\n04001/RJ', 'N_01002_01001_GJ') -> 'N/02001/04001/RJ'; '' if none."""
    m = UPC_RE.search(re.sub(r"\s+", "", str(value or "")))
    return upc_key(m.group(0)) if m else ""


def digits(value):
    """'Phase 2' / 'Cycle 1' / '2.0' / 2 -> '2'; '' when empty."""
    m = re.search(r"\d+", str(value or "").replace(".0", ""))
    return str(int(m.group(0))) if m else ""


def _table(path, sheet=None):
    """Rows of a CSV / TSV / Excel file as dicts with lower-case headers ('UPC code' -> 'upc code')."""
    import pandas as pd
    path = Path(path)
    if path.suffix.lower() in (".xlsx", ".xlsm", ".xls"):
        df = pd.read_excel(path, sheet_name=sheet or 0, dtype=str)
    else:
        text = path.read_text(encoding="utf-8-sig")
        first = next((ln for ln in text.splitlines() if ln.strip()), "")
        if "upc" not in first.lower():                       # no header: one UPC per line
            return [{"upc": ln.split(",")[0]} for ln in text.splitlines() if ln.strip()]
        df = pd.read_csv(path, dtype=str, sep="\t" if "\t" in first else ",", encoding="utf-8-sig")
    df.columns = [str(c).strip().lower() for c in df.columns]
    return df.fillna("").to_dict("records")


def read_list(path=None, upcs=(), sheet=None):
    """[{upc, phase, cycle, zone}] from
       - a simple list: CSV with column upc (+ phase, cycle, zone optional - empty = any), or one UPC per line;
       - the NSV tracker (xlsx / csv): columns Zone, Phase ('Phase 2'), Cycle ('Cycle 1') and the UPC in the first
         column whose name has 'upc' and holds a UPC in that row ('UPC code', 'UPC as ...');
       and / or --upc values. Rows without a valid UPC are skipped (logged)."""
    rows, skipped = [], 0
    for r in (_table(path, sheet) if path else []):
        upc_cols = [k for k in r if "upc" in k]
        upc = next((u for u in (clean_upc(r[k]) for k in upc_cols) if u), "")
        if not upc:
            skipped += 1
            continue
        zone = str(r.get("zone", "")).strip().upper()
        rows.append({"upc": upc, "phase": digits(r.get("phase")), "cycle": digits(r.get("cycle")),
                     "zone": zone if re.fullmatch(r"[A-Z]", zone) else ""})
    if skipped:
        log(f"  {skipped} list row(s) without a valid UPC skipped")
    rows += [{"upc": clean_upc(u) or upc_key(u), "phase": "", "cycle": "", "zone": ""} for u in upcs or []]
    out = []
    for r in rows:
        if r not in out:
            out.append(r)
    return out


# --- the downloads --------------------------------------------------------------------------------------------

def _dirs(root):
    """Folder names directly under root (S3 'prefix/' or local path)."""
    if str(root).startswith("s3://"):
        import boto3
        bucket, _, prefix = str(root)[5:].partition("/")
        prefix = prefix if prefix.endswith("/") or not prefix else prefix + "/"
        names = []
        for page in boto3.client("s3").get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix,
                                                                                  Delimiter="/"):
            names += [p["Prefix"][len(prefix):].rstrip("/") for p in page.get("CommonPrefixes", [])]
        return sorted(n for n in names if n)
    p = Path(root)
    return sorted(x.name for x in p.iterdir() if x.is_dir()) if p.is_dir() else []


def _join(root, name):
    return f"{str(root).rstrip('/')}/{name}" if str(root).startswith("s3://") else str(Path(root) / name)


def find_surveys(raw_root, wanted):
    """(surveys [{zone, phase, cycle, upc, upc_folder}], not found [list rows]) - every Zone / Phase / Cycle folder
    of the downloads holding a listed UPC, filtered by the row's phase / cycle / zone when given."""
    by_upc = {}
    for r in wanted:
        by_upc.setdefault(r["upc"], []).append(r)
    found, hit = [], set()
    for z in (d for d in _dirs(raw_root) if ZONE.match(d)):
        zp = _join(raw_root, z)
        for ph in (d for d in _dirs(zp) if PHASE.match(d)):
            pp = _join(zp, ph)
            for cy in (d for d in _dirs(pp) if CYCLE.match(d)):
                for folder in _dirs(_join(pp, cy)):
                    upc = upc_key(folder)
                    if upc not in by_upc:
                        continue
                    s = {"zone": ZONE.match(z).group(1).upper(), "phase": PHASE.match(ph).group(1),
                         "cycle": CYCLE.match(cy).group(1), "upc": upc, "upc_folder": _join(_join(pp, cy), folder)}
                    for r in by_upc[upc]:
                        if all(not r[k] or r[k] == s[k] for k in ("phase", "cycle", "zone")):
                            hit.add(tuple(r.values()))
                            if not any(all(x[k] == s[k] for k in ("zone", "phase", "cycle", "upc")) for x in found):
                                found.append(s)
    missing = [r for r in wanted if tuple(r.values()) not in hit]
    return found, missing


# --- running run.py -------------------------------------------------------------------------------------------

def _run_log(log_dir, before):
    """(newest new logs/run_* folder, the reason run.py stopped or None)."""
    new = sorted(p for p in Path(log_dir).glob("run_*") if p.is_dir() and p.name not in before)
    if not new:
        return None, None
    folder, reason = new[-1], None
    f = folder / "pipeline.log"
    if f.is_file():
        for line in f.read_text(encoding="utf-8", errors="replace").splitlines():
            if "STOPPED:" in line:
                reason = line.split("STOPPED:", 1)[1].strip()
    return folder, reason


def dropped_dates(folder):
    """['silver: bad date(s) left empty: ...'] from the silver run log (read_dates warnings), [] when none."""
    f = Path(folder) / "pipeline.log" if folder else None
    if not f or not f.is_file():
        return []
    lines = re.findall(r"WARNING: (\d+ date value\(s\) unreadable or out of [^\n]+)",
                       f.read_text(encoding="utf-8", errors="replace"))
    return [f"silver: bad date(s) left empty - {x.strip()}" for x in dict.fromkeys(lines)]


def silver_failures(folder):
    """'silver: <n> table run(s) FAILED - <first error>' when the silver run log reports failed tables, else None
    (silver exits 1 for a data-quality warning and for failed tables alike)."""
    f = Path(folder) / "pipeline.log" if folder else None
    if not f or not f.is_file():
        return None
    text = f.read_text(encoding="utf-8", errors="replace")
    m = re.search(r"table runs FAILED:\s*(\d+)", text)
    if not m or int(m.group(1)) == 0:
        return None
    err = re.findall(r"^\S+\s+\(?[\w ]+\)?\s+FAILED\s+.*$", text, re.M)
    return f"silver: {m.group(1)} table run(s) FAILED" + (f" - {err[0].strip()[:200]}" if err else "")


def silver_dq_failed(folder):
    """True when the silver run log reports a failed data-quality check against D2 ('DQ FAIL: <n>', n > 0)."""
    f = Path(folder) / "pipeline.log" if folder else None
    if not f or not f.is_file():
        return False
    m = re.findall(r"DQ FAIL:\s*(\d+)", f.read_text(encoding="utf-8", errors="replace"))
    return bool(m) and int(m[-1]) > 0


def gold_problem(folder):
    """'failed (row drop)' when gold dropped rows (no upc_id / survey_id / survey_source_id), 'failed (no rows)' when
    it made no ris_view_data row for the survey, else None - read from the gold run log."""
    f = Path(folder) / "pipeline.log" if folder else None
    if not f or not f.is_file():
        return None, ""
    text = f.read_text(encoding="utf-8", errors="replace")
    drops = [(int(n), int(m), what) for n, m, what in
             re.findall(r"Dropped (\d+) / (\d+) rows with an empty ([\w /,]+?):", text) if int(n) > 0]
    if drops:
        return FAILED_ROW_DROP, "gold: " + "; ".join(f"{n} of {m} rows dropped (empty {w.strip()})" for n, m, w in drops)
    if re.search(r"ris_view_data of this run — 0 rows", text):
        return FAILED_NO_ROWS, "gold: no ris_view_data row for this survey"
    return None, ""


def run_py(args, env, log_dir):
    """(exit code, log folder, reason) of one run.py call (always --scheduled --no-write)."""
    cmd = [sys.executable, str(RUN_PY), "--scheduled", "--no-write"] + args
    before = {p.name for p in Path(log_dir).glob("run_*")} if Path(log_dir).is_dir() else set()
    log("  RUN  " + " ".join(cmd[1:]))
    code = subprocess.call(cmd, cwd=str(ROOT), env=env)
    folder, why = _run_log(log_dir, before)
    return code, folder, why


def gold_folder(gold_root, sv):
    """<root>/Zone=A/Phase=1/Cycle=1/UPC=N_02006_03001_JK (same as pipeline/stages.py gold_folder)."""
    return (f"{gold_root.rstrip('/')}/Zone={sv['zone']}/Phase={sv['phase']}/Cycle={sv['cycle']}/"
            f"UPC={sv['upc'].replace('/', '_')}")


def gold_env(base_env, gold_root, sv):
    """Gold of one survey into its own folder: GOLD_SURVEY_ROOT makes run.py (pipeline/stages.py) set
    S3_GOLD_OUTPUT_DIR = <root>/Zone=/Phase=/Cycle=/UPC=; the tables go straight into it (no Latest/ sub folder)."""
    return {**base_env, "GOLD_SURVEY_ROOT": gold_root.rstrip("/"), "S3_GOLD_OUTPUT_DIR": gold_folder(gold_root, sv),
            "RIS_KPI_LATEST_FOLDER": "", "SURVEY_ID_PLACEHOLDER": "True",
            # NSV: survey_id only from a 'Survey Final Approved' wfm_survey_schedule row (WFM: Final or Interim)
            "SURVEY_ID_STATUSES": "Survey Final Approved"}


class StatusFile:
    """logs/nsv_status.csv: one row per survey (zone, phase, cycle, upc), kept across runs. Every change is written at
    once (temp file + rename), so the file shows where a run is - and where a killed run stopped."""

    def __init__(self, path):
        self.path = Path(path)
        self.rows = []
        if self.path.is_file():
            with open(self.path, newline="", encoding="utf-8-sig") as f:
                self.rows = [{c: (r.get(c) or "") for c in STATUS_COLUMNS} for r in csv.DictReader(f)]

    def set(self, survey, **status):
        key = tuple(str(survey.get(k) or "") for k in ("zone", "phase", "cycle", "upc"))
        row = next((r for r in self.rows if tuple(r[k] for k in ("zone", "phase", "cycle", "upc")) == key), None)
        if row is None:
            row = dict(zip(("zone", "phase", "cycle", "upc"), key), **{c: "" for c in STATUS_COLUMNS[4:]})
            self.rows.append(row)
        row.update(status)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, STATUS_COLUMNS)
            w.writeheader()
            w.writerows(self.rows)
        os.replace(tmp, self.path)


def main(argv=None):
    p = argparse.ArgumentParser(prog="python -m upc_flow", description=__doc__.split("\n\n")[0])
    p.add_argument("--upcs", help="CSV / text file: column upc (+ phase, cycle, zone optional), or one UPC per line")
    p.add_argument("--upc", action="append", default=[], help="one UPC (repeatable)")
    p.add_argument("--sheet", help="Excel list: sheet name (default the first sheet)")
    p.add_argument("--zone", help="only list rows of this zone (e.g. A)")
    p.add_argument("--limit", type=int, help="only the first N surveys found (e.g. 1 for a test)")
    p.add_argument("--raw-root", help="NSV downloads root (default RAW_S3_ROOT of .env)")
    p.add_argument("--gold-root", "--gold-dir", dest="gold_root",
                   help=f"gold root; each survey in <root>/Zone=/Phase=/Cycle=/UPC=/ (default UPC_FLOW_GOLD_ROOT, "
                        f"else {GOLD_ROOT_DEFAULT})")
    p.add_argument("--status-file", help="status file kept across runs (default UPC_FLOW_STATUS_FILE, "
                                         "else <LOG_DIR>/nsv_status.csv)")
    p.add_argument("--skip", action="append", default=[], choices=SURVEY_STAGES + ["gold"], help="leave out a stage")
    p.add_argument("--continue-on-warning", default="bronze,silver,images",
                   help="stages whose warning is noted and passed (default bronze,silver,images)")
    p.add_argument("--dry-run", action="store_true", help="only list the surveys found in the downloads")
    o = p.parse_args(argv)

    sys.path.insert(0, str(ROOT))
    from pipeline.settings import load_settings
    s = load_settings()
    raw_root = (o.raw_root or s.get("RAW_S3_ROOT")).strip()
    gold_root = (o.gold_root or s.get("UPC_FLOW_GOLD_ROOT") or GOLD_ROOT_DEFAULT).rstrip("/")
    log_dir = s.path("LOG_DIR", "logs")
    status_path = Path(o.status_file or s.get("UPC_FLOW_STATUS_FILE") or log_dir / "nsv_status.csv")
    wanted = read_list(o.upcs, o.upc, o.sheet)
    if o.zone:
        wanted = [r for r in wanted if r["zone"] in ("", o.zone.strip().upper())]
    if not wanted:
        p.error("no UPC given (--upcs FILE or --upc)")
    if not raw_root:
        p.error("no downloads root: RAW_S3_ROOT is empty in .env (or give --raw-root)")

    log(f"UPC flow | {len(wanted)} list row(s) | downloads {raw_root} | gold -> {gold_root}/Zone=/Phase=/Cycle=/UPC=/ "
        f"| status {status_path} | no database writes")
    surveys, missing = find_surveys(raw_root, wanted)
    if o.limit:
        surveys = surveys[:o.limit]
    for sv in surveys:
        log(f"  found  {sv['upc']}  zone {sv['zone']}  phase {sv['phase']}  cycle {sv['cycle']}   {sv['upc_folder']}")
    for r in missing:
        log(f"  NOT FOUND in the downloads: {r['upc']} phase {r['phase'] or 'any'} cycle {r['cycle'] or 'any'} "
            f"zone {r['zone'] or 'any'}")
    work = log_dir / "upc_flow" / datetime.now().strftime("%Y%m%d_%H%M%S")
    work.mkdir(parents=True, exist_ok=True)
    with open(work / "surveys.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, ["zone", "phase", "cycle", "upc"])
        w.writeheader()
        w.writerows({k: sv[k] for k in ("zone", "phase", "cycle", "upc")} for sv in surveys)
    status = None if o.dry_run else StatusFile(status_path)
    for r in missing if status else []:
        status.set(r, **{c: NOT_FOUND for c in STAGE_COLUMNS})
    if o.dry_run or not surveys:
        log(f"{'dry run - ' if o.dry_run else ''}{len(surveys)} survey(s) found, list: {work / 'surveys.csv'}"
            + ("" if o.dry_run else f" | status: {status_path}"))
        return 0 if surveys else 1

    env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
    if o.raw_root:
        env["RAW_S3_ROOT"] = raw_root
    go_on = {x.strip() for x in o.continue_on_warning.split(",") if x.strip()}
    stages = [x for x in SURVEY_STAGES + ["gold"] if x not in o.skip]
    results = []
    for n, sv in enumerate(surveys, 1):
        log(f"\n######## {n}/{len(surveys)}  {sv['upc']} zone {sv['zone']} phase {sv['phase']} cycle {sv['cycle']}")
        r = {**{k: sv[k] for k in ("zone", "phase", "cycle", "upc")}, "status": "ok", "stopped_at": "",
             "warnings": [], "logs": []}
        status.set(sv, **{col: (SKIPPED if st in o.skip else INCOMPLETE) for st, col in STAGE_COLUMN.items()})
        for stage in stages:
            status.set(sv, **{STAGE_COLUMN[stage]: RUNNING})
            args = ["--only", stage, "--zone", sv["zone"], "--phase", sv["phase"], "--cycle", sv["cycle"],
                    "--upc", sv["upc"]]
            if stage == "gold":
                log(f"  gold -> {gold_folder(gold_root, sv)}/ (Gold/Latest not touched)")
            code, folder, why = run_py(args, gold_env(env, gold_root, sv) if stage == "gold" else env, log_dir)
            r["logs"] += [str(folder)] if folder else []
            if stage == "silver":                     # bad dates the silver run left empty (e.g. '202-07-14')
                r["warnings"] += dropped_dates(folder)
            failed_tables = silver_failures(folder) if stage == "silver" else None
            if failed_tables:                         # silver wrote no / not all tables: gold must not use it
                r["status"], r["stopped_at"] = "failed", failed_tables
                status.set(sv, **{STAGE_COLUMN[stage]: FAILED})
                log(f"  FAILED at silver: {failed_tables} - next survey")
                break
            if code == 0 and stage == "gold":
                problem, note = gold_problem(folder)
                if problem:                           # gold ran, but rows of the survey were dropped / none made
                    r["status"], r["stopped_at"] = "failed", note
                    status.set(sv, **{STAGE_COLUMN[stage]: problem})
                    log(f"  FAILED at gold: {note}")
                    break
            if code == 0:
                status.set(sv, **{STAGE_COLUMN[stage]: COMPLETED})
                continue
            if code == 1 and why and "warning (exit" in why and stage in go_on:
                r["warnings"].append(why)
                status.set(sv, **{STAGE_COLUMN[stage]: COMPLETED})
                log(f"  WARNING passed ({stage}): {why}")
                continue
            r["status"], r["stopped_at"] = "failed", why or f"{stage}: exit code {code}"
            dq = stage == "silver" and silver_dq_failed(folder)
            if dq:
                r["stopped_at"] = f"silver: DQ check against D2 failed - {r['stopped_at']}"
            status.set(sv, **{STAGE_COLUMN[stage]: FAILED_DQ if dq else FAILED})
            log(f"  FAILED at {stage}: {r['stopped_at']} - next survey")
            break
        if r["status"] == "ok" and r["warnings"]:
            r["status"] = "warnings"
        results.append(r)

    with open(work / "results.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, ["zone", "phase", "cycle", "upc", "status", "stopped_at", "warnings", "logs"])
        w.writeheader()
        for r in results:
            w.writerow({**r, "warnings": " | ".join(r["warnings"]), "logs": " ".join(r["logs"])})

    log("\n######## result")
    for r in results:
        log(f"  {r['status']:9s} {r['upc']} zone {r['zone']} phase {r['phase']} cycle {r['cycle']}"
            f"{'  - ' + r['stopped_at'] if r['stopped_at'] else ''}")
    for r in missing:
        log(f"  not found  {r['upc']} phase {r['phase'] or 'any'} cycle {r['cycle'] or 'any'}")
    log(f"gold: {gold_root}/Zone=/Phase=/Cycle=/UPC=/   |   results: {work / 'results.csv'}   |   status: {status_path}")
    return 0 if all(r["status"] in ("ok", "warnings") for r in results) and not missing else 1


if __name__ == "__main__":
    sys.exit(main())
