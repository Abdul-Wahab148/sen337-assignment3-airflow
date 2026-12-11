"""
DAG 1: Fan-out and fan-in (hospital ward census).

Every few hours the hospital takes a bed census. Three wards (ICU, General,
Emergency) report their beds at the same time, so their tasks run in
parallel. A final task joins the three results into one occupancy report.

Concepts: linear dependencies, parallel tasks, and a non-default trigger rule
(all_done) on the join task.
"""

import csv
import os
import random
import time
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param

# One configurable base path. Default: a "data" folder next to the dags folder.
BASE_DIR = Path(
    os.environ.get("HOSPITAL_DATA_DIR", Path(__file__).resolve().parent.parent / "data")
)
CENSUS_DIR = BASE_DIR / "dag1_ward_census"

# Beds in each ward, how full the ward usually is, and how many seconds its census takes.
WARDS = {
    "icu": {"beds": 20, "usual_load": 0.88, "seconds": 6},
    "general": {"beds": 120, "usual_load": 0.75, "seconds": 4},
    "emergency": {"beds": 40, "usual_load": 0.65, "seconds": 2},
}


def prepare_census_folder():
    """Create the output folder and remove the old ward files from the last run."""
    CENSUS_DIR.mkdir(parents=True, exist_ok=True)
    for old_file in CENSUS_DIR.glob("ward_*.csv"):
        old_file.unlink()
    print(f"census folder ready: {CENSUS_DIR}")


def load_bed_register():
    """Write the bed register: how many beds each ward has."""
    with open(CENSUS_DIR / "bed_register.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["ward", "beds_total"])
        for ward, info in WARDS.items():
            writer.writerow([ward, info["beds"]])
    print(f"bed register written for {len(WARDS)} wards")


def read_beds_total(ward):
    with open(CENSUS_DIR / "bed_register.csv") as f:
        for row in csv.DictReader(f):
            if row["ward"] == ward:
                return int(row["beds_total"])
    raise ValueError(f"ward {ward} is not in the bed register")


def collect_ward_census(ward, params):
    """Collect 24 hourly bed readings for one ward, clean them and summarise."""
    print(f"{ward} census START")
    time.sleep(WARDS[ward]["seconds"])  # stands in for calling the ward's system

    if params["fail_ward"] == ward:
        raise RuntimeError(f"{ward} ward system is offline (forced failure)")

    beds_total = read_beds_total(ward)
    rng = random.Random(f"census-{ward}")  # fixed seed: same data on every run
    load = WARDS[ward]["usual_load"]
    low, high = int(beds_total * (load - 0.15)), min(beds_total, int(beds_total * (load + 0.12)))
    readings = [rng.randint(low, high) for _ in range(24)]
    readings[5] = -1  # a broken sensor reading
    readings[17] = beds_total + 9  # an impossible reading (more than the beds)

    clean = [r for r in readings if 0 <= r <= beds_total]
    print(f"{ward}: {len(readings)} readings, {len(readings) - len(clean)} removed")

    avg_occupied = sum(clean) / len(clean)
    avg_pct = round(100 * avg_occupied / beds_total, 1)
    peak_pct = round(100 * max(clean) / beds_total, 1)

    with open(CENSUS_DIR / f"ward_{ward}.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["ward", "beds_total", "avg_occupied", "avg_pct", "peak_pct"])
        writer.writerow([ward, beds_total, round(avg_occupied, 1), avg_pct, peak_pct])
    print(f"{ward} census END: average occupancy {avg_pct}%")


def ward_status(pct):
    if pct >= 90:
        return "CRITICAL"
    if pct >= 80:
        return "HIGH"
    return "NORMAL"


def compile_occupancy_report():
    """Join the ward results. Runs even if a ward failed (trigger_rule=all_done)."""
    lines = ["HOSPITAL OCCUPANCY REPORT", "=" * 50]
    total_beds = 0
    total_occupied = 0.0
    for ward in WARDS:
        ward_file = CENSUS_DIR / f"ward_{ward}.csv"
        if not ward_file.exists():
            lines.append(f"{ward:<10} NO DATA (the ward task did not finish)")
            continue
        with open(ward_file) as f:
            row = next(csv.DictReader(f))
        pct = float(row["avg_pct"])
        total_beds += int(row["beds_total"])
        total_occupied += float(row["avg_occupied"])
        lines.append(
            f"{ward:<10} {pct:>5}% average, {row['peak_pct']:>5}% peak  {ward_status(pct)}"
        )

    if total_beds:
        overall = round(100 * total_occupied / total_beds, 1)
        lines.append("-" * 50)
        lines.append(f"{'hospital':<10} {overall:>5}% of the reporting beds are occupied")

    report = "\n".join(lines)
    (CENSUS_DIR / "hospital_occupancy_report.txt").write_text(report + "\n")
    print(report)


with DAG(
    dag_id="hospital_ward_census_fan_out_fan_in",
    description="Collect ICU, General and Emergency bed census in parallel, then join them into one report.",
    start_date=datetime(2026, 12, 1),
    schedule=None,  # run only when triggered by hand
    catchup=False,
    params={
        # Choose a ward here to make its task fail and watch the all_done join still run.
        "fail_ward": Param("none", type="string", enum=["none", "icu", "general", "emergency"]),
    },
    tags=["sen337", "assignment3", "hospital", "fan-out"],
) as dag:
    prepare = PythonOperator(
        task_id="prepare_census_folder", python_callable=prepare_census_folder
    )
    register = PythonOperator(
        task_id="load_bed_register", python_callable=load_bed_register
    )
    icu = PythonOperator(
        task_id="collect_icu_census",
        python_callable=collect_ward_census,
        op_kwargs={"ward": "icu"},
    )
    general = PythonOperator(
        task_id="collect_general_ward_census",
        python_callable=collect_ward_census,
        op_kwargs={"ward": "general"},
    )
    emergency = PythonOperator(
        task_id="collect_emergency_census",
        python_callable=collect_ward_census,
        op_kwargs={"ward": "emergency"},
    )
    report = PythonOperator(
        task_id="compile_occupancy_report",
        python_callable=compile_occupancy_report,
        trigger_rule="all_done",  # non-default: run once every ward has finished, success or not
    )

    # Linear part, then fan-out to three parallel wards, then fan-in to the report.
    prepare >> register >> [icu, general, emergency] >> report
