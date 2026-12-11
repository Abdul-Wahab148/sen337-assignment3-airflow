"""
DAG 2: Branching pipeline (hospital bed occupancy forecast).

Ingest 60 days of hospital bed history, validate it, forecast tomorrow's
occupancy with a linear trend model, evaluate the model on the last 7 days,
then branch: open the overflow ward if the forecast is above the threshold,
otherwise carry on with normal operations.

Concepts: BranchPythonOperator, XCom (values passed between tasks), retries
with retry_delay, and a join after the branch with a non-default trigger rule.
"""

import csv
import json
import os
import random
import statistics
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import DAG, Param

# One configurable base path. Default: a "data" folder next to the dags folder.
BASE_DIR = Path(
    os.environ.get("HOSPITAL_DATA_DIR", Path(__file__).resolve().parent.parent / "data")
)
FORECAST_DIR = BASE_DIR / "dag2_forecast"
RAW_FILE = FORECAST_DIR / "bed_history_raw.csv"
CLEAN_FILE = FORECAST_DIR / "bed_history_clean.csv"

TOTAL_BEDS = 250
HISTORY_DAYS = 60
TRAIN_WINDOW = 21  # the model looks at the last 21 days


def ingest_bed_history():
    """Generate 60 days of daily bed records (fixed seed) and save the raw CSV."""
    FORECAST_DIR.mkdir(parents=True, exist_ok=True)
    rng = random.Random(337)  # fixed seed: same data on every run
    first_day = date(2026, 10, 1)
    rows = []
    for i in range(HISTORY_DAYS):
        trend = 170 + i * 0.9  # occupancy slowly rises over the two months
        occupied = int(trend + rng.randint(-8, 8))
        rows.append([str(first_day + timedelta(days=i)), TOTAL_BEDS, occupied])

    rows[12][2] = ""  # missing value
    rows[30][2] = TOTAL_BEDS + 40  # more patients than beds: impossible
    rows[45][2] = -5  # negative count: impossible

    with open(RAW_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["date", "beds_total", "beds_occupied"])
        writer.writerows(rows)
    print(f"ingested {len(rows)} rows into {RAW_FILE.name}")
    return len(rows)  # stored as an XCom


def validate_bed_history(ti):
    """Remove impossible rows. Fail if too few good rows are left."""
    raw_rows = ti.xcom_pull(task_ids="ingest_bed_history")  # XCom from the task before
    print(f"validating {raw_rows} rows")

    good = []
    with open(RAW_FILE) as f:
        for row in csv.DictReader(f):
            value = row["beds_occupied"]
            if value == "" or not 0 <= int(value) <= int(row["beds_total"]):
                print(f"removed bad row: {row}")
                continue
            good.append(row)

    if len(good) < TRAIN_WINDOW + 7:
        raise ValueError(f"only {len(good)} good rows, not enough to train")

    with open(CLEAN_FILE, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["date", "beds_total", "beds_occupied"])
        writer.writeheader()
        writer.writerows(good)
    print(f"{len(good)} of {raw_rows} rows passed validation")
    return len(good)


def read_occupied():
    with open(CLEAN_FILE) as f:
        return [int(row["beds_occupied"]) for row in csv.DictReader(f)]


def fit_and_predict(history):
    """Fit a straight line to the history and predict the next day."""
    x = list(range(len(history)))
    slope, intercept = statistics.linear_regression(x, history)
    return slope * len(history) + intercept


def forecast_occupancy(ti, params):
    """Forecast tomorrow's occupied beds. Has retries for a flaky data source."""
    print(f"forecast attempt {ti.try_number}")
    if ti.try_number <= params["flaky_attempts"]:
        raise RuntimeError("bed management system timed out (simulated flaky failure)")

    occupied = read_occupied()
    predicted_beds = round(fit_and_predict(occupied[-TRAIN_WINDOW:]), 1)
    predicted_pct = round(100 * predicted_beds / TOTAL_BEDS, 1)
    print(f"forecast for tomorrow: {predicted_beds} beds = {predicted_pct}% occupancy")
    return {"predicted_beds": predicted_beds, "predicted_pct": predicted_pct}


def evaluate_forecast(ti):
    """Back-test the model on the last 7 days and report its mean absolute error."""
    occupied = read_occupied()
    errors = []
    for day in range(len(occupied) - 7, len(occupied)):
        guess = fit_and_predict(occupied[day - TRAIN_WINDOW:day])
        errors.append(abs(guess - occupied[day]))
    mae_beds = round(sum(errors) / len(errors), 1)

    forecast = ti.xcom_pull(task_ids="forecast_occupancy")
    result = {**forecast, "mae_beds": mae_beds}
    (FORECAST_DIR / "evaluation.json").write_text(json.dumps(result, indent=2))
    print(f"back-test error: {mae_beds} beds on average over the last 7 days")
    return result


def decide_bed_capacity(ti, params):
    """Branch: return the task_id of the path to follow."""
    result = ti.xcom_pull(task_ids="evaluate_forecast")
    threshold = params["overflow_threshold"]
    if result["predicted_pct"] >= threshold:
        chosen = "open_overflow_ward"
    else:
        chosen = "normal_operations"
    print(f"forecast {result['predicted_pct']}% vs threshold {threshold}%: choosing {chosen}")
    return chosen


def open_overflow_ward(ti, params):
    result = ti.xcom_pull(task_ids="evaluate_forecast")
    limit_beds = TOTAL_BEDS * params["overflow_threshold"] / 100
    extra_beds = int(result["predicted_beds"] - limit_beds) + 1
    message = f"OVERFLOW: open the overflow ward and prepare {extra_beds} extra beds"
    (FORECAST_DIR / "decision.txt").write_text(message + "\n")
    print(message)
    return message


def normal_operations(ti):
    result = ti.xcom_pull(task_ids="evaluate_forecast")
    message = f"NORMAL: {result['predicted_pct']}% forecast, no extra beds needed"
    (FORECAST_DIR / "decision.txt").write_text(message + "\n")
    print(message)
    return message


def notify_bed_manager(ti):
    """Runs after whichever branch was chosen."""
    decision = ti.xcom_pull(task_ids=["open_overflow_ward", "normal_operations"])
    decision = [d for d in decision if d]  # the skipped branch has no XCom
    result = ti.xcom_pull(task_ids="evaluate_forecast")
    print(f"message to bed manager: {decision[0]} (model error {result['mae_beds']} beds)")


with DAG(
    dag_id="hospital_occupancy_forecast_branching",
    description="Forecast tomorrow's bed occupancy and branch to open the overflow ward or keep normal operations.",
    start_date=datetime(2026, 12, 1),
    schedule=None,  # run only when triggered by hand
    catchup=False,
    params={
        "overflow_threshold": Param(85, type="integer", minimum=50, maximum=100),
        # Set to 1 or 2 to make forecast_occupancy fail that many times and watch the retries.
        "flaky_attempts": Param(0, type="integer", minimum=0, maximum=5),
    },
    tags=["sen337", "assignment3", "hospital", "branch", "xcom"],
) as dag:
    ingest = PythonOperator(task_id="ingest_bed_history", python_callable=ingest_bed_history)
    validate = PythonOperator(
        task_id="validate_bed_history", python_callable=validate_bed_history
    )
    forecast = PythonOperator(
        task_id="forecast_occupancy",
        python_callable=forecast_occupancy,
        retries=2,  # three attempts in total
        retry_delay=timedelta(seconds=5),
    )
    evaluate = PythonOperator(task_id="evaluate_forecast", python_callable=evaluate_forecast)
    decide = BranchPythonOperator(
        task_id="decide_bed_capacity", python_callable=decide_bed_capacity
    )
    overflow = PythonOperator(task_id="open_overflow_ward", python_callable=open_overflow_ward)
    normal = PythonOperator(task_id="normal_operations", python_callable=normal_operations)
    notify = PythonOperator(
        task_id="notify_bed_manager",
        python_callable=notify_bed_manager,
        trigger_rule="none_failed_min_one_success",  # one branch is always skipped
    )

    ingest >> validate >> forecast >> evaluate >> decide
    decide >> [overflow, normal] >> notify
