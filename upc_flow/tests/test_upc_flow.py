"""upc_flow rules with a local downloads folder and a fake run.py (no AWS, no DB)."""
import json
import os
import sys
import textwrap
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from upc_flow import run as flow  # noqa: E402


def downloads(tmp_path):
    raw = tmp_path / "raw"
    for z, p, c, u in [("Zone B", "Phase 1", "Cycle 1", "N_01002_01001_GJ"),
                       ("Zone B", "Phase 1", "Cycle 2", "N_01002_01001_GJ"),
                       ("Zone B", "Phase 2", "Cycle 1", "N-08009-04001-GJ"),
                       ("Zone D", "Phase 1", "Cycle 1", "N_99999_00000_XX")]:
        (raw / z / p / c / u / "Road" / "Deliverable 1 - RAMS Data").mkdir(parents=True)
    return raw


def test_read_list_csv_text_and_cli(tmp_path):
    f = tmp_path / "l.csv"
    f.write_text("upc,phase,cycle,zone\nN/01002/01001/GJ,1,1.0,\nn_08009_04001_gj,,,b\n", encoding="utf-8")
    rows = flow.read_list(f, ["N-02001-12001-GJ"])
    assert rows == [{"upc": "N/01002/01001/GJ", "phase": "1", "cycle": "1", "zone": ""},
                    {"upc": "N/08009/04001/GJ", "phase": "", "cycle": "", "zone": "B"},
                    {"upc": "N/02001/12001/GJ", "phase": "", "cycle": "", "zone": ""}]
    t = tmp_path / "l.txt"
    t.write_text("N/01002/01001/GJ\nN/01002/01001/GJ\n", encoding="utf-8")
    assert len(flow.read_list(t)) == 1


def test_find_surveys_filters_phase_cycle_and_reports_missing(tmp_path):
    raw = downloads(tmp_path)
    wanted = flow.read_list(None, []) + [
        {"upc": "N/01002/01001/GJ", "phase": "1", "cycle": "2", "zone": ""},
        {"upc": "N/08009/04001/GJ", "phase": "", "cycle": "", "zone": ""},
        {"upc": "N/01002/01001/GJ", "phase": "3", "cycle": "1", "zone": ""},     # not in the downloads
    ]
    found, missing = flow.find_surveys(str(raw), wanted)
    assert [(s["upc"], s["zone"], s["phase"], s["cycle"]) for s in found] == [
        ("N/01002/01001/GJ", "B", "1", "2"), ("N/08009/04001/GJ", "B", "2", "1")]
    assert missing == [{"upc": "N/01002/01001/GJ", "phase": "3", "cycle": "1", "zone": ""}]   # list rows as given


def test_upc_without_phase_finds_every_cycle(tmp_path):
    found, _ = flow.find_surveys(str(downloads(tmp_path)), flow.read_list(None, ["N/01002/01001/GJ"]))
    assert [(s["phase"], s["cycle"]) for s in found] == [("1", "1"), ("1", "2")]


FAKE = textwrap.dedent("""
    import json, os, sys, time
    from pathlib import Path
    a = sys.argv[1:]
    stage = a[a.index("--only") + 1]
    upc = a[a.index("--upc") + 1] if "--upc" in a else "-"
    rec = Path(os.environ["FAKE_RECORD"])
    calls = json.loads(rec.read_text()) if rec.exists() else []
    calls.append({"args": a, "gold_dir": os.environ.get("S3_GOLD_OUTPUT_DIR"), "root": os.environ.get("GOLD_SURVEY_ROOT"),
                  "latest": os.environ.get("RIS_KPI_LATEST_FOLDER"), "ph": os.environ.get("SURVEY_ID_PLACEHOLDER"),
                  "statuses": os.environ.get("SURVEY_ID_STATUSES"),
                  "pull": os.environ.get("SILVER_PULL_PREVIOUS"), "keep": os.environ.get("SILVER_KEEP_LOCAL"),
                  "log_s3": os.environ.get("LOG_S3_URI"),
                  "end": os.environ.get("NSV_SURVEY_END_DATE")})
    rec.write_text(json.dumps(calls))
    codes = json.loads(os.environ.get("FAKE_CODES", "{}"))
    code = codes.get(f"{stage}:{upc}", 0)
    d = Path(os.environ["LOG_DIR"]) / f"run_{time.time_ns()}"
    d.mkdir(parents=True)
    why = "warning (exit 1) - scheduled runs stop on warnings" if code == 1 else f"exit code {code}"
    extra = os.environ.get("FAKE_LOG_" + stage.upper(), "")
    (d / "pipeline.log").write_text(extra + (f"!! STOPPED: {stage} {upc}: {why}\\n" if code else "Every step OK\\n"), encoding="utf-8")
    sys.exit(code)
""")


@pytest.fixture
def fake(tmp_path, monkeypatch):
    script = tmp_path / "fake_run.py"
    script.write_text(FAKE, encoding="utf-8")
    monkeypatch.setattr(flow, "RUN_PY", script)
    monkeypatch.setenv("FAKE_RECORD", str(tmp_path / "calls.json"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("RAW_S3_ROOT", str(downloads(tmp_path)))
    monkeypatch.setenv("S3_GOLD_OUTPUT_DIR", "s3://b/DHMS/NSV/Gold")
    monkeypatch.delenv("UPC_FLOW_GOLD_ROOT", raising=False)
    monkeypatch.delenv("UPC_FLOW_STATUS_FILE", raising=False)
    monkeypatch.setenv("UPC_FLOW_STATUS_S3", str(tmp_path / "shared" / "new_surveys_status.csv"))   # stands in for S3
    monkeypatch.delenv("GOLD_SURVEY_ROOT", raising=False)
    monkeypatch.setattr(flow, "survey_end_dates", lambda db_dir: dict(END_DATES))
    return tmp_path


END_DATES = {("N/01002/01001/GJ", "1", "1"): "2026-05-01", ("N/01002/01001/GJ", "1", "2"): "2026-06-01",
             ("N/08009/04001/GJ", "2", "1"): "2026-07-14"}


def status_rows(tmp_path):
    import csv
    with open(tmp_path / "shared" / "new_surveys_status.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def calls(tmp_path):
    return json.loads((tmp_path / "calls.json").read_text())


ROOT = "s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys"


def test_stages_per_survey_gold_per_survey_folder_never_push(fake):
    code = flow.main(["--upc", "N/01002/01001/GJ"])
    assert code == 0
    c = calls(fake)
    stages = [x["args"][x["args"].index("--only") + 1] for x in c]
    assert stages == ["bronze", "silver", "images", "gold", "bronze", "silver", "images", "gold"]
    assert all("--no-write" in x["args"] and "--scheduled" in x["args"] for x in c)
    assert not any(s.startswith("push") for s in stages)
    gold = [x for x in c if "gold" in x["args"]]
    assert [g["gold_dir"] for g in gold] == [f"{ROOT}/Zone=B/Phase=1/Cycle=1/UPC=N_01002_01001_GJ",
                                             f"{ROOT}/Zone=B/Phase=1/Cycle=2/UPC=N_01002_01001_GJ"]
    assert all(g["root"] == ROOT and g["latest"] == "" and g["ph"] == "True" for g in gold)
    assert all(g["statuses"] == "Survey Final Approved" for g in gold)             # NSV: final approved only
    assert all(x["gold_dir"] == "s3://b/DHMS/NSV/Gold" and not x["root"] for x in c if "gold" not in x["args"])
    rows = status_rows(fake)
    assert [(r["zone"], r["phase"], r["cycle"], r["upc"]) for r in rows] == [
        ("B", "1", "1", "N/01002/01001/GJ"), ("B", "1", "2", "N/01002/01001/GJ")]
    assert all(r[c] == "completed" for r in rows for c in flow.STAGE_COLUMN.values())


def test_warning_passes_failure_skips_survey_but_not_others(fake, monkeypatch):
    monkeypatch.setenv("FAKE_CODES", json.dumps({"bronze:N/01002/01001/GJ": 1, "silver:N/08009/04001/GJ": 3}))
    code = flow.main(["--upc", "N/01002/01001/GJ", "--upc", "N/08009/04001/GJ"])
    assert code == 1
    c = calls(fake)
    stages = [(x["args"][x["args"].index("--only") + 1], x["args"][x["args"].index("--upc") + 1]) for x in c]
    assert ("images", "N/01002/01001/GJ") in stages and ("gold", "N/01002/01001/GJ") in stages   # warning passed
    assert ("images", "N/08009/04001/GJ") not in stages                    # silver failed -> survey stopped
    assert ("gold", "N/08009/04001/GJ") not in stages
    notes = " ".join(r["note"] for r in status_rows(fake))
    assert "warning" in notes and "exit code 3" in notes
    st = {r["upc"] + r["cycle"]: r for r in status_rows(fake)}
    assert st["N/01002/01001/GJ1"]["bronze_status"] == "completed"              # passed warning = finished
    bad = st["N/08009/04001/GJ1"]
    assert (bad["bronze_status"], bad["silver_status"], bad["image_status"], bad["gold_status"]) == \
        ("completed", "failed", "incomplete", "incomplete")


def test_dry_run_and_skip(fake):
    assert flow.main(["--upc", "N/01002/01001/GJ", "--dry-run"]) == 0
    assert not (fake / "calls.json").exists()
    assert not (fake / "shared" / "new_surveys_status.csv").exists()              # dry run: no status rows
    assert flow.main(["--upc", "N/08009/04001/GJ", "--skip", "images", "--gold-root", "s3://b/x"]) == 0
    c = calls(fake)
    assert [x["args"][x["args"].index("--only") + 1] for x in c] == ["bronze", "silver", "gold"]
    assert c[-1]["gold_dir"] == "s3://b/x/Zone=B/Phase=2/Cycle=1/UPC=N_08009_04001_GJ"
    assert status_rows(fake)[0]["image_status"] == "skipped"


def test_status_file_not_found_running_and_kept_across_runs(fake, monkeypatch):
    assert flow.main(["--upc", "N/01002/01001/GJ", "--limit", "1"]) == 0
    assert flow.main(["--upc", "N/77777/00001/ZZ"]) == 1                    # not in the downloads
    rows = status_rows(fake)
    assert len(rows) == 2                                                 # second run added a row
    nf = rows[1]
    assert nf["upc"] == "N/77777/00001/ZZ" and all(nf[c] == "not found" for c in flow.STAGE_COLUMN.values())
    # a run killed during silver: bronze completed, silver stays running
    monkeypatch.setattr(flow, "run_py", lambda args, env, log_dir: (_ for _ in ()).throw(KeyboardInterrupt)
                        if "silver" in args else (0, None, None))
    with pytest.raises(KeyboardInterrupt):
        flow.main(["--upc", "N/01002/01001/GJ", "--limit", "1"])
    r = status_rows(fake)[0]
    assert len(status_rows(fake)) == 2                                    # same survey: row updated, not added
    assert (r["bronze_status"], r["silver_status"], r["image_status"], r["gold_status"]) == \
        ("completed", "running", "incomplete", "incomplete")


def test_underscore_download_folders(tmp_path):
    raw = tmp_path / "raw"
    (raw / "Zone_A" / "Phase_2" / "Cycle_1" / "N_02006_03001_JK" / "x").mkdir(parents=True)
    found, missing = flow.find_surveys(str(raw), flow.read_list(None, ["N/02006/03001/JK"]))
    assert [(s["zone"], s["phase"], s["cycle"], s["upc"]) for s in found] == [("A", "2", "1", "N/02006/03001/JK")]
    assert not missing


def test_stage_env_lets_the_environment_override_env_file(monkeypatch):
    from pipeline.settings import Settings
    s = Settings({"S3_GOLD_OUTPUT_DIR": "s3://b/Gold", "OTHER": "x"})
    monkeypatch.setenv("S3_GOLD_OUTPUT_DIR", "s3://b/Gold/Latest_v2")
    env = s.stage_env()
    assert env["S3_GOLD_OUTPUT_DIR"] == "s3://b/Gold/Latest_v2" and env["OTHER"] == "x"


def test_read_nsv_tracker_columns(tmp_path):
    import pandas as pd
    df = pd.DataFrame({"S. No.": [201, 228, 367, 999], "Zone": ["A", "B", "C", "A"],
                       "Phase": ["Phase 2", "Phase 2", "Phase 3", "Phase 3"],
                       "Cycle": ["Cycle 1", "Cycle 1", "Cycle 1", "Cycle 1"],
                       "UPC code": ["N/02007/11001/HR", "N/02001/\n04001/RJ", "", "not a upc"],
                       "UPC as per contract": ["", "", "N/02008/01001/MP", ""]})
    x = tmp_path / "tracker.xlsx"
    df.to_excel(x, index=False)
    rows = flow.read_list(x)
    assert rows == [{"upc": "N/02007/11001/HR", "phase": "2", "cycle": "1", "zone": "A"},
                    {"upc": "N/02001/04001/RJ", "phase": "2", "cycle": "1", "zone": "B"},
                    {"upc": "N/02008/01001/MP", "phase": "3", "cycle": "1", "zone": "C"}]
    c = tmp_path / "tracker.csv"
    df.to_csv(c, index=False)
    assert flow.read_list(c) == rows


def test_limit_and_zone(fake):
    assert flow.main(["--upc", "N/01002/01001/GJ", "--limit", "1"]) == 0
    c = calls(fake)
    assert len([x for x in c if x["args"][x["args"].index("--only") + 1] == "bronze"]) == 1


def test_silver_with_failed_tables_stops_the_survey(fake, monkeypatch):
    monkeypatch.setenv("FAKE_CODES", json.dumps({"silver:N/08009/04001/GJ": 1}))
    monkeypatch.setenv("FAKE_LOG_SILVER", "UPCs: 1 | table runs FAILED: 1 | DQ FAIL: 0\n"
                                          "N_08009_04001_GJ (load) FAILED 0 0 OutOfBoundsDatetime: 202-07-14\n")
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 1
    stages = [x["args"][x["args"].index("--only") + 1] for x in calls(fake)]
    assert stages == ["bronze", "silver"]                     # no images, no gold
    r = status_rows(fake)[0]
    assert (r["silver_status"], r["image_status"], r["gold_status"]) == ("failed", "incomplete", "incomplete")
    note = status_rows(fake)[0]["note"]
    assert "table run(s) FAILED" in note and "OutOfBoundsDatetime" in note


def test_dropped_dates_reported_and_survey_goes_on(fake, monkeypatch):
    monkeypatch.setenv("FAKE_LOG_SILVER", "  WARNING: 1 date value(s) unreadable or out of 1900-2100 → empty, "
                                          "e.g. ['202-07-14']\nUPCs: 1 | table runs FAILED: 0 | DQ FAIL: 0\n")
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 0
    stages = [x["args"][x["args"].index("--only") + 1] for x in calls(fake)]
    assert stages == ["bronze", "silver", "images", "gold"]          # moved forward
    assert "202-07-14" in status_rows(fake)[0]["note"]


def test_silver_dq_fail_status_and_no_gold(fake, monkeypatch):
    monkeypatch.setenv("FAKE_CODES", json.dumps({"silver:N/08009/04001/GJ": 3}))
    monkeypatch.setenv("FAKE_LOG_SILVER", "UPCs: 1 | table runs FAILED: 0 | DQ FAIL: 1\n"
                                          "N_08009_04001_GJ (DQ vs D2)   FAIL    42     NaN 6/42 checks pass\n")
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 1
    assert [x["args"][x["args"].index("--only") + 1] for x in calls(fake)] == ["bronze", "silver"]
    r = status_rows(fake)[0]
    assert (r["bronze_status"], r["silver_status"], r["image_status"], r["gold_status"]) == \
        ("completed", "failed (DQ)", "incomplete", "incomplete")
    assert "DQ check against D2 failed" in r["note"]


def test_gold_row_drop_status(fake, monkeypatch):
    monkeypatch.setenv("FAKE_LOG_GOLD", "2026-12-24 | WARNING | ris_kpi.ris_view.db_ids | Dropped 8 / 8 rows with an "
                                        "empty upc_id / survey_id / survey_source_id:\n upc phase ...\n")
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 1
    r = status_rows(fake)[0]
    assert (r["silver_status"], r["image_status"], r["gold_status"]) == ("completed", "completed", "failed (row drop)")
    assert "8 of 8 rows dropped" in r["note"]


def test_gold_failure_status(fake, monkeypatch):
    monkeypatch.setenv("FAKE_CODES", json.dumps({"gold:N/08009/04001/GJ": 1}))
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 1
    assert status_rows(fake)[0]["gold_status"] == "failed"


def test_status_file_written_to_shared_location_and_silver_keeps_nothing_local(fake):
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 0
    shared = (fake / "shared" / "new_surveys_status.csv").read_text(encoding="utf-8")
    assert "N/08009/04001/GJ,completed,completed,completed,completed" in shared
    assert all(x["pull"] == "0" and x["keep"] == "0" for x in calls(fake))   # silver: no copies on the EC2 disk


def test_two_servers_share_one_status_file(tmp_path):
    shared = tmp_path / "s3" / "new_surveys_status.csv"
    a = flow.StatusFile(tmp_path / "a.csv", str(shared))
    b = flow.StatusFile(tmp_path / "b.csv", str(shared))
    a.set({"zone": "A", "phase": "1", "cycle": "1", "upc": "N/1"}, bronze_status="running")
    b.set({"zone": "B", "phase": "1", "cycle": "1", "upc": "N/2"}, bronze_status="completed")
    a.set({"zone": "A", "phase": "1", "cycle": "1", "upc": "N/1"}, bronze_status="completed", silver_status="failed (DQ)")
    rows = {r["upc"]: r for r in flow._read_rows(shared)}
    assert set(rows) == {"N/1", "N/2"}                                   # neither server lost the other's row
    assert rows["N/1"]["silver_status"] == "failed (DQ)" and rows["N/2"]["bronze_status"] == "completed"
    c = flow.StatusFile(tmp_path / "c.csv", str(shared))                # a new run starts from the shared file
    assert {flow.StatusFile._key(r)[3] for r in c.rows} == {"N/1", "N/2"}


def test_status_s3_unreachable_keeps_local_copy(tmp_path, monkeypatch):
    def boom(*a, **k):
        raise OSError("no network")
    monkeypatch.setattr(flow, "_read_rows", lambda loc: [] if not str(loc).startswith("s3://") else boom())
    s = flow.StatusFile(tmp_path / "local.csv", "s3://bucket/x.csv")
    s.set({"zone": "A", "phase": "1", "cycle": "1", "upc": "N/1"}, bronze_status="completed")
    assert "N/1" in (tmp_path / "local.csv").read_text(encoding="utf-8")


def test_nothing_of_the_run_left_on_disk(fake):
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 0
    logs = fake / "logs"
    left = [p for p in logs.rglob("*") if p.is_file() and p.name != ".lock"] if logs.exists() else []
    assert left == []                                                     # stage logs deleted, no local status
    assert all(x["log_s3"] == "none" for x in calls(fake))               # run.py copies no log folder to S3


def test_default_status_file_name():
    assert flow.STATUS_S3_DEFAULT == "s3://dhms-new-stgae/DHMS/NSV/Pipeline/logs/new_surveys_status.csv"


def test_end_date_from_wfm_schedule_given_to_the_stages(fake):
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 0
    assert {x["end"] for x in calls(fake)} == {"2026-07-14"}


def test_no_end_date_silver_not_run(fake, monkeypatch):
    monkeypatch.setattr(flow, "survey_end_dates", lambda db_dir: {})
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 1
    assert [x["args"][x["args"].index("--only") + 1] for x in calls(fake)] == ["bronze"]
    r = status_rows(fake)[0]
    assert (r["bronze_status"], r["silver_status"], r["image_status"], r["gold_status"]) == \
        ("completed", "failed", "incomplete", "incomplete")
    assert "scheduled_date" in r["note"]


def test_end_dates_unreadable_stops(fake, monkeypatch):
    def boom(db_dir):
        raise FileNotFoundError("No wfm_survey_schedule")
    monkeypatch.setattr(flow, "survey_end_dates", boom)
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 2
    assert not (fake / "calls.json").exists()


def test_survey_end_dates_reads_scheduled_date_final_approved(tmp_path):
    import pandas as pd
    pd.DataFrame({
        "id": ["a", "b", "c", "d", "e"],
        "upc": ["N/08009/04001/GJ", "N_08009_04001_GJ", "N/01002/01001/GJ", "N/01002/01001/GJ", "N/5/5/XX"],
        "survey_phase": ["Phase 2", "2", "1", "1", "1"], "survey_cycle": ["Cycle 1", "1", "1", "1", "1"],
        "current_status": ["Survey Final Approved", "Survey Interim Approved", "Survey Final Approved",
                           "Survey Final Approved", "Validation in Progress"],
        "scheduled_date": ["2026-07-14 00:00:00", "2026-01-01", "2026-05-01", "2026-05-09", "2026-02-02"],
    }).to_csv(tmp_path / "wfm_survey_schedule.csv", index=False)
    got = flow.survey_end_dates(str(tmp_path))
    assert got == {("N/08009/04001/GJ", "2", "1"): "2026-07-14"}          # interim ignored; 01002: two dates -> none


def test_silver_dq_warning_goes_on_and_is_noted(fake, monkeypatch):
    monkeypatch.setenv("FAKE_LOG_SILVER", "UPCs: 1 | table runs FAILED: 0 | DQ WARNING: 1\n"
                                          "DQ vs D2 WARNING N_08009_04001_GJ: 39/58 checks pass "
                                          "(details: dq/dq_summary.csv, dq/dq_mismatches.csv)\n")
    assert flow.main(["--upc", "N/08009/04001/GJ"]) == 0
    assert [x["args"][x["args"].index("--only") + 1] for x in calls(fake)] == ["bronze", "silver", "images", "gold"]
    r = status_rows(fake)[0]
    assert (r["silver_status"], r["image_status"], r["gold_status"]) == ("completed", "completed", "completed")
    assert "DQ vs D2 warning: 39/58 checks pass" in r["note"]
