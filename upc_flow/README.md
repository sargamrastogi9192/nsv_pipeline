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
Result of one run: `logs/upc_flow/<time>/results.csv` (status, where it stopped, the passed warnings, the run log
folders) + `surveys.csv`.

## Status file (all runs)

`logs/nsv_status.csv` - one row per survey, **kept across runs**: run 10 UPCs today and 20 tomorrow, the file has all
of them; a survey run again gets its row updated (not a second row).

```
zone,phase,cycle,upc,bronze_status,silver_status,image_status,gold_status
A,2,1,N/02006/03001/JK,completed,completed,completed,completed
B,2,1,N/02015/03002/GJ,completed,failed (DQ),incomplete,incomplete
D,1,2,N/04018/05002/AP,completed,completed,completed,failed (row drop)
C,3,1,N/04019/04001/MP,completed,running,incomplete,incomplete
,2,1,N/99999/00000/XX,not found,not found,not found,not found
```

| Value | Meaning |
|---|---|
| `completed` | the stage finished (a passed data-quality warning counts as finished) |
| `failed` | the stage failed (exit code / silver tables that failed) |
| `failed (DQ)` | silver: the check against D2 failed -> silver not saved, images / gold not run |
| `failed (row drop)` | gold ran but dropped rows of the survey (empty upc_id / survey_id / survey_source_id - e.g. the UPC is not in master_upc_project) |
| `failed (no rows)` | gold ran but made no ris_view_data row for the survey |
| `incomplete` | not reached, because an earlier stage failed |
| `running` | the stage started and never finished - the run was killed / the server stopped in the middle |
| `not found` | the UPC (with the phase / cycle / zone of the list) is not in the NSV downloads |
| `skipped` | left out with `--skip` |

The reason of every failure (DQ, dropped rows, error) is in `logs/upc_flow/<time>/results.csv` (`stopped_at`).

Every change is written at once, so the file always shows where a run is. `cat logs/nsv_status.csv` or open it in
Excel; `grep -v ",completed,completed,completed,completed$" logs/nsv_status.csv` lists the surveys to look at.

Settings (`.env` or environment): `RAW_S3_ROOT` (downloads), `UPC_FLOW_GOLD_ROOT` (gold root, default
`s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys`), `UPC_FLOW_STATUS_FILE` (default `logs/nsv_status.csv`).

Tests: `python -m pytest -q upc_flow/tests`
