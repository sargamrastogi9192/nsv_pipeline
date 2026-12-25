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
3b. Survey end date (= detected_on): wfm_survey_schedule.scheduled_date (DB export in S3_DB_TABLES_DIR) of the row with
   the same upc + survey_phase + survey_cycle and current_status 'Survey Final Approved', given to silver as
   NSV_SURVEY_END_DATE; no such date -> silver is not run for the survey (failed, note says why). The start date
   comes from the D2 Inputs (Thresholds) 'Date of Survey' (silver).
4. ONE log file, on S3 (UPC_FLOW_STATUS_S3, default s3://dhms-new-stgae/DHMS/NSV/Pipeline/logs/new_surveys_status.csv),
   written at every change; one row per survey, kept across runs and shared by
   several servers (each write replaces only the rows of its own run; a re-run of a survey updates its row):
       zone, phase, cycle, upc, bronze_status, silver_status, image_status, gold_status, note (why it failed)
   running = started and not finished (stays so when the run is killed) | completed = finished (a passed
   data-quality warning counts as finished; a failed DQ check against D2 is only a warning: silver is saved, its
   dq/ report too, and the note says e.g. 'DQ vs D2 warning: 39/58 checks pass') | failed = the stage failed |
   failed (DQ) = (older silver code only) the check against D2 stopped silver | failed (row drop) = gold dropped rows of the survey (no upc_id /
   survey_id / survey_source_id) | failed (no rows) = gold made no row for it | incomplete = not reached (an earlier
   stage failed) | not found = the UPC is not in the downloads | skipped = left out with --skip.
5. Disk: silver does not keep its data on the EC2 disk (SILVER_PULL_PREVIOUS=0, SILVER_KEEP_LOCAL=0): the bronze copy
   and the silver output are removed once uploaded to S3; a failed silver uploads its dq report to
   Silver/_failed/<Zone/Phase/Cycle/UPC>/ and keeps nothing either.
6. Nothing is kept on the EC2 disk: silver removes its data once in S3, and the stage logs (logs/run_<time>/,
   bronze/logs/) are deleted as soon as upc_flow has read them. Only if S3 cannot be written does the status go to
   logs/new_surveys_status.csv (a warning says so). push_silver / push_gold are never run.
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
STATUS_COLUMNS = ["zone", "phase", "cycle", "upc", "bronze_status", "silver_status", "image_status", "gold_status",
                  "note"]
STAGE_COLUMNS = ["bronze_status", "silver_status", "image_status", "gold_status"]   # + note: why it failed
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


def silver_dq_warning(folder):
    """'DQ vs D2 warning: 39/58 checks pass' when the silver run log reports a failed check against D2 - silver is
    saved anyway (the DQ is a warning; its reports are in Silver/<survey>/dq/), else ''."""
    f = Path(folder) / "pipeline.log" if folder else None
    if not f or not f.is_file():
        return ""
    m = re.findall(r"DQ vs D2 WARNING [^:]*: (.+?) \(details", f.read_text(encoding="utf-8", errors="replace"))
    return f"DQ vs D2 warning: {m[-1]} (report: Silver/<survey>/dq/)" if m else ""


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


STATUS_S3_DEFAULT = "s3://dhms-new-stgae/DHMS/NSV/Pipeline/logs/new_surveys_status.csv"
KEY = ("zone", "phase", "cycle", "upc")


def _read_rows(location):
    """Rows of a status CSV on S3 or on disk ([] when it does not exist yet)."""
    import io
    if str(location).startswith("s3://"):
        import boto3
        bucket, _, key = str(location)[5:].partition("/")
        try:
            body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8-sig")
        except Exception as e:                                     # noqa: BLE001
            if "NoSuchKey" in type(e).__name__ or "NoSuchKey" in str(e) or "404" in str(e):
                return []
            raise
        reader = csv.DictReader(io.StringIO(body))
    else:
        if not Path(location).is_file():
            return []
        reader = csv.DictReader(io.StringIO(Path(location).read_text(encoding="utf-8-sig")))
    return [{c: (r.get(c) or "") for c in STATUS_COLUMNS} for r in reader]


def _write_rows(location, rows):
    """Status CSV to S3 (one put) or to disk (temp file + rename)."""
    import io
    buf = io.StringIO()
    w = csv.DictWriter(buf, STATUS_COLUMNS, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    if str(location).startswith("s3://"):
        import boto3
        bucket, _, key = str(location)[5:].partition("/")
        boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=buf.getvalue().encode("utf-8"),
                                      ContentType="text/csv")
        return
    path = Path(location)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(buf.getvalue(), encoding="utf-8")
    os.replace(tmp, path)


class StatusFile:
    """new_surveys_status.csv - the ONE log file of the NSV runs, on S3 (UPC_FLOW_STATUS_S3, default
    s3://dhms-new-stgae/DHMS/NSV/Pipeline/logs/new_surveys_status.csv). One row per survey (zone, phase, cycle, upc),
    kept across runs; every change is written at once, so it shows where a run is - and where a killed run stopped.
    Each write reads the S3 file first and replaces only the rows of the surveys THIS run changed, so two servers can
    share it. Nothing is written on the EC2 disk - except when S3 cannot be written: then a warning, and the rows go
    to the fallback file (logs/new_surveys_status.csv) so they are not lost. remote=None: the local file only."""

    def __init__(self, path, remote=None):
        self.path = Path(path)                                    # fallback / local-only file
        self.remote = remote
        self.touched = {}                                         # key -> row changed by this run
        self.rows = []
        try:
            self.rows = _read_rows(self.remote or self.path)
        except Exception as e:                                    # noqa: BLE001
            log(f"  WARNING: status file {self.remote} not readable ({type(e).__name__}: {e})")
            self.rows = _read_rows(self.path)

    @staticmethod
    def _key(row):
        return tuple(str(row.get(k) or "") for k in KEY)

    def _merge(self, other):
        """Rows of `other` (the shared file) for surveys this run did not change replace / add to self.rows."""
        mine = {self._key(r): r for r in self.rows}
        for r in other:
            k = self._key(r)
            if k not in self.touched:
                mine[k] = r
        order = [self._key(r) for r in other]
        self.rows = sorted(mine.values(), key=lambda r: order.index(self._key(r)) if self._key(r) in order else len(order))

    def set(self, survey, **status):
        key = self._key(survey)
        row = next((r for r in self.rows if self._key(r) == key), None)
        if row is None:
            row = dict(zip(KEY, key), **{c: "" for c in STATUS_COLUMNS[4:]})
            self.rows.append(row)
        row.update(status)
        self.touched[key] = row
        if not self.remote:
            _write_rows(self.path, self.rows)
            return
        try:                                                      # newest shared file + this run's rows
            self._merge(_read_rows(self.remote))
            _write_rows(self.remote, self.rows)
        except Exception as e:                                    # noqa: BLE001
            log(f"  WARNING: status file {self.remote} not written ({type(e).__name__}: {e}) - saved to {self.path}")
            _write_rows(self.path, self.rows)


# survey end date of an NSV survey (= detected_on): wfm_survey_schedule.scheduled_date of the row with the same
# upc + survey_phase + survey_cycle and current_status 'Survey Final Approved' (the DB export in S3_DB_TABLES_DIR).
# The start date is not needed: silver takes it from the D2 Inputs (Thresholds) 'Date of Survey'.
END_DATE_COLUMN = "scheduled_date"
END_DATE_STATUS = "Survey Final Approved"
DB_TABLES_DEFAULT = "s3://dhms-new-stgae/DHMS/DIC/PROD/Latest"


def survey_end_dates(db_dir):
    """{(upc, phase, cycle): 'YYYY-MM-DD'} from wfm_survey_schedule.scheduled_date (Final Approved rows); a survey
    with several different dates is left out (logged). Raises when the table / its columns cannot be read."""
    sys.path.insert(0, str(ROOT / "gold" / "src"))
    import pandas as pd
    from ris_kpi.common.db_ids import _number
    from ris_kpi.common.db_tables import find_db_table, read_db_table
    from ris_kpi.common.keys import upc_slash
    location = find_db_table(db_dir, "wfm_survey_schedule")
    w = read_db_table(location)
    need = ["upc", "survey_phase", "survey_cycle", "current_status", END_DATE_COLUMN]
    missing = [c for c in need if c not in w.columns]
    if missing:
        raise ValueError(f"wfm_survey_schedule ({location}) has no column(s) {', '.join(missing)}")
    final = w["current_status"].astype("string").str.strip().str.lower() == END_DATE_STATUS.lower()
    df = pd.DataFrame({"upc": upc_slash(w["upc"].astype("string").str.strip()),
                       "phase": _number(w["survey_phase"]), "cycle": _number(w["survey_cycle"]),
                       "date": pd.to_datetime(w[END_DATE_COLUMN], errors="coerce").dt.strftime("%Y-%m-%d")})
    df = df[final.fillna(False).to_numpy()].dropna().drop_duplicates()
    n = df.groupby(["upc", "phase", "cycle"])["date"].transform("nunique")
    for (u, ph, cy), g in df[n > 1].groupby(["upc", "phase", "cycle"]):
        log(f"  WARNING: {u} phase {ph} cycle {cy}: several {END_DATE_COLUMN} values {sorted(g['date'])} - none used")
    ok = df[n == 1]
    log(f"  survey end dates: {len(ok)} survey(s) with a '{END_DATE_STATUS}' {END_DATE_COLUMN} in {location}")
    return {(u, str(ph), str(cy)): d for u, ph, cy, d in zip(ok["upc"], ok["phase"], ok["cycle"], ok["date"])}


def remove(path):
    """Delete a local file / folder of this run (logs, survey lists) - nothing of a run stays on the EC2 disk."""
    import shutil
    if path and Path(path).is_dir():
        shutil.rmtree(path, ignore_errors=True)
    elif path and Path(path).exists():
        Path(path).unlink(missing_ok=True)


BRONZE_LOGS = ROOT / "bronze" / "logs"         # bronze/run_download.py writes its log + folder mapping here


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
    p.add_argument("--status-s3", help=f"the status file on S3 (default UPC_FLOW_STATUS_S3, else {STATUS_S3_DEFAULT}; "
                                       "'none' = a local file instead)")
    p.add_argument("--status-file", help="local file used only when S3 cannot be written / with --status-s3 none "
                                         "(default UPC_FLOW_STATUS_FILE, else <LOG_DIR>/new_surveys_status.csv)")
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
    status_path = Path(o.status_file or s.get("UPC_FLOW_STATUS_FILE") or log_dir / "new_surveys_status.csv")
    status_s3 = (o.status_s3 or s.get("UPC_FLOW_STATUS_S3") or STATUS_S3_DEFAULT).strip()
    status_s3 = None if status_s3.lower() in ("none", "off", "-") else status_s3
    wanted = read_list(o.upcs, o.upc, o.sheet)
    if o.zone:
        wanted = [r for r in wanted if r["zone"] in ("", o.zone.strip().upper())]
    if not wanted:
        p.error("no UPC given (--upcs FILE or --upc)")
    if not raw_root:
        p.error("no downloads root: RAW_S3_ROOT is empty in .env (or give --raw-root)")

    log(f"UPC flow | {len(wanted)} list row(s) | downloads {raw_root} | gold -> {gold_root}/Zone=/Phase=/Cycle=/UPC=/ "
        f"| status {status_s3 or status_path} | no database writes")
    surveys, missing = find_surveys(raw_root, wanted)
    if o.limit:
        surveys = surveys[:o.limit]
    for sv in surveys:
        log(f"  found  {sv['upc']}  zone {sv['zone']}  phase {sv['phase']}  cycle {sv['cycle']}   {sv['upc_folder']}")
    for r in missing:
        log(f"  NOT FOUND in the downloads: {r['upc']} phase {r['phase'] or 'any'} cycle {r['cycle'] or 'any'} "
            f"zone {r['zone'] or 'any'}")
    status = None if o.dry_run else StatusFile(status_path, status_s3)
    for r in missing if status else []:
        status.set(r, **{**{c: NOT_FOUND for c in STAGE_COLUMNS}, "note": "UPC not in the NSV downloads"})
    if o.dry_run or not surveys:
        log(f"{'dry run - ' if o.dry_run else ''}{len(surveys)} survey(s) found"
            + ("" if o.dry_run else f" | status: {status_s3 or status_path}"))
        return 0 if surveys else 1

    # silver keeps nothing on the EC2 disk: no local copy of the other UPCs' silver tables (the display_defect_id
    # counter reads S3 itself) and its own bronze / silver copy is removed once uploaded (silver/run_silver_s3.sh)
    try:
        end_dates = survey_end_dates(s.get("S3_DB_TABLES_DIR") or DB_TABLES_DEFAULT)
    except Exception as e:                                       # noqa: BLE001
        log(f"STOP: survey end dates not readable ({type(e).__name__}: {e}) - silver needs them "
            f"(wfm_survey_schedule.{END_DATE_COLUMN})")
        return 2
    env = {**os.environ, "PYTHONIOENCODING": "utf-8", "SILVER_PULL_PREVIOUS": "0", "SILVER_KEEP_LOCAL": "0",
           # the status file is the only log: run.py does not copy its log folders to S3 (and upc_flow deletes them)
           "LOG_S3_URI": "none"}
    if o.raw_root:
        env["RAW_S3_ROOT"] = raw_root
    go_on = {x.strip() for x in o.continue_on_warning.split(",") if x.strip()}
    stages = [x for x in SURVEY_STAGES + ["gold"] if x not in o.skip]
    results = []
    for n, sv in enumerate(surveys, 1):
        log(f"\n######## {n}/{len(surveys)}  {sv['upc']} zone {sv['zone']} phase {sv['phase']} cycle {sv['cycle']}")
        r = {**{k: sv[k] for k in ("zone", "phase", "cycle", "upc")}, "status": "ok", "stopped_at": "",
             "warnings": []}
        status.set(sv, **{col: (SKIPPED if st in o.skip else INCOMPLETE) for st, col in STAGE_COLUMN.items()},
                   note="")
        end_date = end_dates.get((sv["upc"], sv["phase"], sv["cycle"]))
        sv_env = {**env, "NSV_SURVEY_END_DATE": end_date or ""}    # start: D2 Inputs 'Date of Survey' (silver)
        for stage in stages:
            if stage == "silver" and not end_date:                 # silver would stop: detected_on = end date
                why = (f"silver: no survey end date - no '{END_DATE_STATUS}' row with {END_DATE_COLUMN} in "
                       f"wfm_survey_schedule for this upc + phase + cycle (or several different dates)")
                r["status"], r["stopped_at"] = "failed", why
                status.set(sv, **{STAGE_COLUMN[stage]: FAILED}, note=why)
                log(f"  FAILED at silver: {why} - next survey")
                break
            status.set(sv, **{STAGE_COLUMN[stage]: RUNNING})
            args = ["--only", stage, "--zone", sv["zone"], "--phase", sv["phase"], "--cycle", sv["cycle"],
                    "--upc", sv["upc"]]
            if stage == "gold":
                log(f"  gold -> {gold_folder(gold_root, sv)}/ (Gold/Latest not touched)")
            bronze_logs = set(BRONZE_LOGS.glob("*")) if BRONZE_LOGS.is_dir() else set()
            code, folder, why = run_py(args, gold_env(sv_env, gold_root, sv) if stage == "gold" else sv_env, log_dir)
            # what the stage log says, read before the log is deleted (nothing of a run is kept on the EC2 disk)
            if stage == "silver":                     # bad dates the silver run left empty (e.g. '202-07-14')
                r["warnings"] += dropped_dates(folder)
            failed_tables = silver_failures(folder) if stage == "silver" else None
            dq = stage == "silver" and silver_dq_failed(folder)
            if stage == "silver" and code == 0 and silver_dq_warning(folder):   # silver saved, DQ reported
                r["warnings"].append(silver_dq_warning(folder))
            problem, problem_note = gold_problem(folder) if stage == "gold" and code == 0 else (None, "")
            remove(folder)
            for f in (set(BRONZE_LOGS.glob("*")) - bronze_logs) if BRONZE_LOGS.is_dir() else ():
                remove(f)
            if failed_tables:                         # silver wrote no / not all tables: gold must not use it
                r["status"], r["stopped_at"] = "failed", failed_tables
                status.set(sv, **{STAGE_COLUMN[stage]: FAILED}, note=failed_tables)
                log(f"  FAILED at silver: {failed_tables} - next survey")
                break
            if problem:                               # gold ran, but rows of the survey were dropped / none made
                r["status"], r["stopped_at"] = "failed", problem_note
                status.set(sv, **{STAGE_COLUMN[stage]: problem}, note=problem_note)
                log(f"  FAILED at gold: {problem_note}")
                break
            if code == 0:
                status.set(sv, **{STAGE_COLUMN[stage]: COMPLETED}, note=" | ".join(r["warnings"]))
                continue
            if code == 1 and why and "warning (exit" in why and stage in go_on:
                r["warnings"].append(why)
                status.set(sv, **{STAGE_COLUMN[stage]: COMPLETED}, note=" | ".join(r["warnings"]))
                log(f"  WARNING passed ({stage}): {why}")
                continue
            r["status"], r["stopped_at"] = "failed", why or f"{stage}: exit code {code}"
            if dq:
                r["stopped_at"] = f"silver: DQ check against D2 failed (report: Silver/_failed/) - {r['stopped_at']}"
            status.set(sv, **{STAGE_COLUMN[stage]: FAILED_DQ if dq else FAILED}, note=r["stopped_at"])
            log(f"  FAILED at {stage}: {r['stopped_at']} - next survey")
            break
        if r["status"] == "ok" and r["warnings"]:
            r["status"] = "warnings"
            status.set(sv, note=" | ".join(r["warnings"]))
        results.append(r)

    log("\n######## result")
    for r in results:
        log(f"  {r['status']:9s} {r['upc']} zone {r['zone']} phase {r['phase']} cycle {r['cycle']}"
            f"{'  - ' + r['stopped_at'] if r['stopped_at'] else ''}")
    for r in missing:
        log(f"  not found  {r['upc']} phase {r['phase'] or 'any'} cycle {r['cycle'] or 'any'}")
    log(f"gold: {gold_root}/Zone=/Phase=/Cycle=/UPC=/   |   status: {status_s3 or status_path}")
    return 0 if all(r["status"] in ("ok", "warnings") for r in results) and not missing else 1


if __name__ == "__main__":
    sys.exit(main())
