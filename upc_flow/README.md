# UPC flow

Runs the pipeline for a **list of UPCs** straight from the **NSV downloads** (`RAW_S3_ROOT` of `.env`), not from WFM:
**bronze → silver → images → gold**. Nothing is written to the database (no push_silver / push_gold, every call
`--no-write`).

| Layer | Where it goes |
|---|---|
| Bronze, Silver | the usual folders (`Bronze/`, `Silver/` of `.env`) - same as every run |
| Gold | one folder per survey: `s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/Zone=A/Phase=1/Cycle=1/UPC=N_02006_03001_JK/<table>.csv` (+ `year=/month=/day=/` history in it). Gold runs right after that survey's images. `Gold/Latest`, which push_gold reads, is never touched |
| survey_id | from `survey_data_map` as always; a survey without one gets the placeholder `<UPC>_P<phase>_C<cycle>_<hash>` (same on every run, so a re-run overwrites its rows) |

## The list

CSV with a `upc` column; `phase`, `cycle`, `zone` optional (empty = every one found in the downloads). Or a text
file with one UPC per line, or `--upc` on the command line. See `upcs.example.csv`.

```
upc,phase,cycle,zone
N/01002/01001/GJ,1,1,
N/01002/01001/GJ,1,2,
N/02001/12001/GJ,,,
```

**The NSV tracker sheet works as it is** (`.xlsx` or `.csv`): columns `Zone`, `Phase` (`Phase 2`), `Cycle`
(`Cycle 1`) and the UPC from the first column whose name has `upc` and holds a UPC in that row (`UPC code`, then
`UPC as per contract`). Rows without a valid UPC are skipped. `--sheet` picks the Excel sheet, `--zone A` keeps one
zone, `--limit 1` runs only the first survey found (a test).

## Commands (EC2, in tmux)

```bash
cd /root/dhms/dhms-nsv-pipeline
.venv/bin/python -m upc_flow --upcs my_upcs.csv --dry-run      # which surveys are in the downloads
.venv/bin/python -m upc_flow --upcs my_upcs.csv                # run them
.venv/bin/python -m upc_flow --upc N/01002/01001/GJ             # one UPC, every phase / cycle found
.venv/bin/python -m upc_flow --upcs my_upcs.csv --skip images   # without the image upload
.venv/bin/python -m upc_flow --upcs tracker.xlsx --zone A --limit 1   # tracker sheet, first survey only
.venv/bin/python -m upc_flow --upcs my_upcs.csv --gold-root s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys_test
```

Per survey each stage is its own `run.py --scheduled --no-write --only <stage>` (bronze, silver, images, gold); a
warning of bronze / silver / images (data quality) is noted and the next stage runs, a failure stops that survey only.
The result of every survey goes to the one log file below (S3).

## Survey dates

| Date | From |
|---|---|
| end date (= detected_on, the survey's date in silver and gold) | `wfm_survey_schedule.scheduled_date` (DB export in `S3_DB_TABLES_DIR`) of the row with the same upc + survey_phase + survey_cycle and `current_status` = `Survey Final Approved` |
| start date | the D2 Inputs (Thresholds) sheet, 'Date of Survey' (silver) |

No such end date (no Final Approved row, or several different dates) -> silver is not run for that survey:
`silver_status` = `failed`, `note` says why. The table not readable at all -> the run stops before any survey.

## The one log file: new_surveys_status.csv on S3

`s3://dhms-new-stgae/DHMS/NSV/Pipeline/logs/new_surveys_status.csv` - written straight to S3 at every change, so it
always shows where a run is (also after a killed run). One row per survey, **kept across runs**: run 10 UPCs today
and 20 tomorrow, the file has all of them; a survey run again gets its row updated (not a second row). **Several
servers share it**: each write reads the S3 file and replaces only the rows of its own run.

```
zone,phase,cycle,upc,bronze_status,silver_status,image_status,gold_status,note
A,2,1,N/02006/03001/JK,completed,completed,completed,completed,
B,2,1,N/02015/03002/GJ,completed,failed (DQ),incomplete,incomplete,silver: DQ check against D2 failed (report: Silver/_failed/) - ...
D,1,2,N/04018/05002/AP,completed,completed,completed,failed (row drop),gold: 8 of 8 rows dropped (empty upc_id / survey_id / survey_source_id)
C,3,1,N/04019/04001/MP,completed,running,incomplete,incomplete,
,2,1,N/99999/00000/XX,not found,not found,not found,not found,UPC not in the NSV downloads
```

| Value | Meaning |
|---|---|
| `completed` | the stage finished (a passed data-quality warning counts as finished; it is in `note`) |
| `failed` | the stage failed (exit code / silver tables that failed) |
| `failed (DQ)` | silver: the check against D2 failed -> silver not saved, images / gold not run; dq report in `Silver/_failed/` |
| `failed (row drop)` | gold ran but dropped rows of the survey (empty upc_id / survey_id / survey_source_id - e.g. the UPC is not in master_upc_project) |
| `failed (no rows)` | gold ran but made no ris_view_data row for the survey |
| `incomplete` | not reached, because an earlier stage failed |
| `running` | the stage started and never finished - the run was killed / the server stopped in the middle |
| `not found` | the UPC (with the phase / cycle / zone of the list) is not in the NSV downloads |
| `skipped` | left out with `--skip` |

`note`: why a stage failed, or the warnings that were passed. S3 cannot be written -> a warning on the screen and the
rows go to `logs/new_surveys_status.csv` instead, so nothing is lost.

## Disk of the EC2

Nothing of a run stays on the EC2 disk. Silver: it does not copy the other UPCs' silver tables (16-23 GB; the display_defect_id
counter reads them from S3), and its own bronze copy and silver output are removed as soon as they are in S3. A failed
silver (e.g. DQ) uploads its dq report to `Silver/_failed/Zone=/Phase=/Cycle=/UPC=/` and removes its local copy too.
(`SILVER_PULL_PREVIOUS=1` / `SILVER_KEEP_LOCAL=1` switch this off.) Bronze, images and gold work on S3 only. The
stage logs (`logs/run_<time>/`, `bronze/logs/`) are deleted as soon as upc_flow has read them; the status file is the
only log.

Settings (`.env` or environment): `RAW_S3_ROOT` (downloads), `UPC_FLOW_GOLD_ROOT` (gold root, default
`s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys`), `UPC_FLOW_STATUS_S3` (status file on S3),
`UPC_FLOW_STATUS_FILE` (used only when S3 cannot be written).

Tests: `python -m pytest -q upc_flow/tests`
