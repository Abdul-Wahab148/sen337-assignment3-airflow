"""
DAG 3: Scheduled and idempotent (daily hospital occupancy file).

Every day at 02:00 UTC the hospital writes one occupancy report for that day.
Every file name contains the run's logical date, and every file is opened in
write mode, so re-running a date overwrites the same files instead of adding
duplicate rows.

Concepts: a cron schedule, catchup chosen on purpose, BashOperator, and
idempotent date-based output.
"""

import csv
import os
import random
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

# One configurable base path. Default: a "data" folder next to the dags folder.
BASE_DIR = Path(
    os.environ.get("HOSPITAL_DATA_DIR", Path(__file__).resolve().parent.parent / "data")
)
REPORT_DIR = BASE_DIR / "dag3_daily_reports"

WARD_BEDS = {"icu": 20, "general": 120, "emergency": 40, "pediatrics": 30, "maternity": 25}

# The run's logical date as YYYY-MM-DD, the same value as {{ ds }}.
# In Airflow 3 a manual run may have no logical date, so it falls back to the
# moment the run was created (run_after). Scheduled runs always use the logical date.
REPORT_DATE = "{{ (dag_run.logical_date or dag_run.run_after) | ds }}"

# Environment variables given to every BashOperator (both values are templated).
BASH_ENV = {"REPORT_DIR": str(REPORT_DIR), "REPORT_DATE": REPORT_DATE}


def extract_daily_census(report_date):
    """Write the raw census for the run's date. The seed is the date, never the clock."""
    rng = random.Random(report_date)  # same date -> same data, on every rerun
    with open(REPORT_DIR / f"raw_census_{report_date}.csv", "w", newline="") as f:  # "w" overwrites
        writer = csv.writer(f)
        writer.writerow(["date", "ward", "beds_total", "beds_occupied"])
        for ward, beds in WARD_BEDS.items():
            writer.writerow([report_date, ward, beds, rng.randint(int(beds * 0.5), beds)])
        writer.writerow([report_date, "general", 120, ""])  # a broken row that cleaning removes
    print(f"raw census written for {report_date}")


def clean_daily_census(report_date):
    """Drop rows with a missing or impossible bed count."""
    with open(REPORT_DIR / f"raw_census_{report_date}.csv") as f:
        rows = list(csv.DictReader(f))
    good = [
        r for r in rows
        if r["beds_occupied"] != "" and 0 <= int(r["beds_occupied"]) <= int(r["beds_total"])
    ]
    with open(REPORT_DIR / f"clean_census_{report_date}.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["date", "ward", "beds_total", "beds_occupied"])
        writer.writeheader()
        writer.writerows(good)
    print(f"{report_date}: kept {len(good)} of {len(rows)} rows")


def compute_occupancy_report(report_date):
    """Compute occupancy per ward. Write to a .tmp file, then rename it in one step."""
    with open(REPORT_DIR / f"clean_census_{report_date}.csv") as f:
        rows = list(csv.DictReader(f))

    final_file = REPORT_DIR / f"occupancy_report_{report_date}.csv"
    tmp_file = REPORT_DIR / f"occupancy_report_{report_date}.csv.tmp"
    with open(tmp_file, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["date", "ward", "occupancy_pct", "status"])
        for r in rows:
            pct = round(100 * int(r["beds_occupied"]) / int(r["beds_total"]), 1)
            status = "CRITICAL" if pct >= 90 else "HIGH" if pct >= 80 else "NORMAL"
            writer.writerow([report_date, r["ward"], pct, status])
    os.replace(tmp_file, final_file)  # a reader never sees half a file
    print(f"report written: {final_file.name}")


with DAG(
    dag_id="hospital_daily_occupancy_report",
    description="Daily 02:00 UTC hospital occupancy report, one file per logical date, safe to re-run.",
    start_date=datetime(2026, 12, 7),
    schedule="0 2 * * *",  # cron: minute 0, hour 2, every day (02:00 UTC = 07:00 in Pakistan)
    catchup=True,  # fill every missed day: each run only touches its own date's files
    max_active_runs=3,  # catch-up runs at most 3 days at the same time
    tags=["sen337", "assignment3", "hospital", "scheduled", "idempotent"],
) as dag:
    prepare = BashOperator(
        task_id="prepare_report_folder",
        bash_command='mkdir -p "$REPORT_DIR" && echo "report folder ready for $REPORT_DATE"',
        env=BASH_ENV,
        append_env=True,  # keep the normal environment (PATH etc.) as well
    )
    extract = PythonOperator(
        task_id="extract_daily_census",
        python_callable=extract_daily_census,
        op_kwargs={"report_date": REPORT_DATE},
    )
    clean = PythonOperator(
        task_id="clean_daily_census",
        python_callable=clean_daily_census,
        op_kwargs={"report_date": REPORT_DATE},
    )
    compute = PythonOperator(
        task_id="compute_occupancy_report",
        python_callable=compute_occupancy_report,
        op_kwargs={"report_date": REPORT_DATE},
    )
    flag_critical = BashOperator(
        task_id="flag_critical_wards",
        # grep keeps the CRITICAL lines, wc -l counts them, > overwrites the file (never >>)
        bash_command=(
            'grep "CRITICAL" "$REPORT_DIR/occupancy_report_$REPORT_DATE.csv" | wc -l '
            '> "$REPORT_DIR/critical_wards_$REPORT_DATE.txt" && '
            'echo "critical wards on $REPORT_DATE: $(cat "$REPORT_DIR/critical_wards_$REPORT_DATE.txt")"'
        ),
        env=BASH_ENV,
        append_env=True,
    )
    verify = BashOperator(
        task_id="verify_no_duplicate_rows",
        # 1 header + 5 wards = 6 lines. An append on a rerun would make more, and the task fails.
        bash_command=(
            'lines=$(wc -l < "$REPORT_DIR/occupancy_report_$REPORT_DATE.csv") && '
            'echo "occupancy_report_$REPORT_DATE.csv has $lines lines" && '
            'test "$lines" -eq 6'
        ),
        env=BASH_ENV,
        append_env=True,
    )

    prepare >> extract >> clean >> compute >> flag_critical >> verify
