# SEN 337 Assignment 3: Hospital Bed Occupancy DAGs in Apache Airflow

**Name:** ABDUL WAHAB
**Enrollment number:** 02-131232-049
**Course:** SEN 337 Introduction to ML Ops, Bahria University Karachi, Fall 2026

All three DAGs use one domain: **hospital bed occupancy**. Each DAG generates its own small,
synthetic CSV data with a fixed random seed, so no data has to be downloaded and every run is
repeatable. Everything runs locally on CPU.

| File | dag_id | Tasks | Concepts |
|---|---|---|---|
| `dags/dag1_fan_out_fan_in.py` | `hospital_ward_census_fan_out_fan_in` | 6 | Linear and parallel dependencies, non-default trigger rule |
| `dags/dag2_branching_pipeline.py` | `hospital_occupancy_forecast_branching` | 8 | Branching, XCom, retries |
| `dags/dag3_scheduled_idempotent.py` | `hospital_daily_occupancy_report` | 6 | Cron schedule, catchup, BashOperator, idempotent output |

## DAG 1: Ward census, fan-out and fan-in

The hospital takes a bed census of three wards. `prepare_census_folder` and `load_bed_register`
run in a line, then the DAG fans out to `collect_icu_census`, `collect_general_ward_census` and
`collect_emergency_census`, which run **in parallel** because none depends on another. Each ward
task generates 24 hourly bed readings, removes impossible readings, and writes the ward's average
and peak occupancy. The DAG then fans in to `compile_occupancy_report`, which uses the
**non-default trigger rule `all_done`**: it runs once every ward has finished, even if one ward
failed, and marks a failed ward as `NO DATA` in the report. To see this, trigger the DAG with the
config `{"fail_ward": "icu"}`.

## DAG 2: Occupancy forecast with a branch

`ingest_bed_history` creates 60 days of hospital bed history and returns the row count as an
**XCom**. `validate_bed_history` reads that XCom, removes rows with missing or impossible values
and fails if too few rows are left. `forecast_occupancy` fits a linear trend to the last 21 days
and predicts tomorrow's occupancy. It has **`retries=2` and `retry_delay=timedelta(seconds=5)`**
for a flaky data source. To see the retries, trigger with `{"flaky_attempts": 2}`.
`evaluate_forecast` back-tests the model on the last 7 days (mean absolute error in beds) and
passes the forecast and the error on as an XCom. `decide_bed_capacity` is a
**BranchPythonOperator**: if the forecast is at or above `overflow_threshold` (default 85%), it
chooses `open_overflow_ward`, otherwise `normal_operations`, and the other path is skipped.
`notify_bed_manager` joins the two paths with the trigger rule `none_failed_min_one_success`, so
it runs whichever path was taken. To take the other path, trigger with `{"overflow_threshold": 95}`.

## DAG 3: Scheduled, idempotent daily report

This DAG runs on the **cron schedule `0 2 * * *`** (every day at 02:00 UTC). For each run it
writes `raw_census_<date>.csv`, `clean_census_<date>.csv`, `occupancy_report_<date>.csv` and
`critical_wards_<date>.txt`. Every file name contains the run's **logical date**, every file is
opened in write mode (`"w"`, and `>` in Bash, never `>>`), and the random seed is the date itself.
That means re-running a date **overwrites the same files** with the same content instead of adding
duplicates, so the DAG is **idempotent**. Two tasks are **BashOperators**: `flag_critical_wards`
uses `grep "CRITICAL" ... | wc -l` to count critical wards, and `verify_no_duplicate_rows` checks
with `wc -l` that the report still has exactly 6 lines (1 header + 5 wards) after any rerun.

**Catchup choice:** `catchup=True` is set on purpose, because each run reads and writes only the
files for its own logical date, so filling in every missed day since the start date is safe and
gives the hospital one occupancy report per day with no duplicates.

## Setup

Tested with **Apache Airflow 3.4.0** and **Python 3.12** on **Ubuntu 24.04 in WSL2** (Windows).
Airflow runs only on Linux or macOS, so on Windows use WSL2.

```bash
# 1. Get the code
git clone https://github.com/Abdul-Wahab148/sen337-assignment3-airflow.git
cd sen337-assignment3-airflow

# 2. Create a virtual environment and install Airflow 3.4.0 (pinned by the constraints file)
sudo apt install -y python3-venv
python3 -m venv ~/airflow-venv
source ~/airflow-venv/bin/activate
pip install -r requirements.txt

# 3. Point Airflow at this folder (its dags/ folder becomes the Airflow dags folder)
export AIRFLOW_HOME="$PWD"
export AIRFLOW__CORE__LOAD_EXAMPLES=False              # show only these three DAGs
export AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=30     # notice new DAG files within 30 s

# 4. Start every Airflow component (scheduler, API server / UI, DAG processor, triggerer)
airflow standalone
```

Open <http://localhost:8080> and log in as `admin`. The password is printed in the terminal the
first time Airflow starts, and is saved in `simple_auth_manager_passwords.json.generated`
(this file is in `.gitignore`). Switch each DAG on with its toggle, then press **Trigger**.

Output files are written to a `data/` folder next to `dags/`. To write them somewhere else, set
one base path before starting Airflow: `export HOSPITAL_DATA_DIR=/some/other/folder`.

Useful commands (in a second terminal, after the same `source` and `export` lines):

```bash
airflow dags list                      # the three DAGs
airflow dags list-import-errors        # should print "No data found"
airflow dags trigger hospital_occupancy_forecast_branching -c '{"overflow_threshold": 95}'
```

## Screenshots

DAG 1 Graph view:

![DAG 1 graph](screenshots/dag1_graph.png)

DAG 2 Graph view:

![DAG 2 graph](screenshots/dag2_graph.png)

DAG 3 Graph view:

![DAG 3 graph](screenshots/dag3_graph.png)

A successful run (Grid view):

![Successful run](screenshots/successful_run.png)

## Repository structure

```
sen337-assignment3-airflow/
  dags/
    dag1_fan_out_fan_in.py
    dag2_branching_pipeline.py
    dag3_scheduled_idempotent.py
  screenshots/
  README.md
  requirements.txt
  .gitignore
```
