"""
### aq_daily_pipeline

Every morning at **06:30 IST**, collect **yesterday's** hourly air quality and weather for
20 Indian cities, load it into the warehouse, rebuild the dbt models and check the counts.

```
resolve_target_date ─┬─> extract_air_quality ─┬─> load_raw ─> dbt_source_freshness
                     └─> extract_weather ─────┘                 ─> dbt_build ─> check_row_counts
```

* **Which day:** the run's data interval starts at 06:30 IST the day before, so a run is
  always about the previous IST day, also when it is re-run or caught up later.
  To process one specific date by hand, trigger the DAG with `target_date` = `YYYY-MM-DD`.
* **Retries:** 3 per task with exponential backoff (2, 4, 8 minutes); after the last one a
  failure callback logs the error and, if `ALERT_WEBHOOK_URL` is set, posts it there.
* **Idempotent:** re-running a date overwrites that date's raw files and replaces its rows.
* **Catch-up:** if the laptop was off at 06:30, the missed days run when Airflow starts.
* Every task is one command (`python -m ingestion.<tool>`), the same command you would run by
  hand. Airflow schedules, orders and retries them; the logic lives in `ingestion/` and dbt.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import date, datetime, timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, CronTriggerTimetable, Param, get_current_context, task

log = logging.getLogger(__name__)

IST = "Asia/Kolkata"
PROJECT_DIR = os.environ.get("AQ_PROJECT_DIR", "/opt/airflow/project")
PIPELINE_PYTHON = os.environ.get("AQ_PIPELINE_PYTHON", "/opt/airflow/pipeline-venv/bin/python")
TARGET_DATE = "{{ ti.xcom_pull(task_ids='resolve_target_date') }}"


def compute_target_date(
    target_date_param: str | None, data_interval_start: datetime | None, run_after: datetime
) -> str:
    """The IST day a run processes: the param if given, else the data interval's start day,
    else the day before the run was triggered (manual runs without a logical date)."""
    if target_date_param:
        return date.fromisoformat(target_date_param).isoformat()
    if data_interval_start is not None:
        return pendulum.instance(data_interval_start).in_timezone(IST).date().isoformat()
    return (pendulum.instance(run_after).in_timezone(IST) - timedelta(days=1)).date().isoformat()


@task
def resolve_target_date() -> str:
    context = get_current_context()
    day = compute_target_date(
        context["params"].get("target_date"),
        context.get("data_interval_start"),
        context["dag_run"].run_after,
    )
    log.info("this run processes %s (IST)", day)
    return day


def notify_failure(context) -> None:
    """Called once a task has failed for good (after its retries)."""
    ti = context.get("ti")
    message = (
        f"aq_daily_pipeline: task {getattr(ti, 'task_id', '?')} failed "
        f"(run {getattr(context.get('dag_run'), 'run_id', '?')}, try {getattr(ti, 'try_number', '?')}): "
        f"{context.get('exception')}"
    )
    log.error(message)
    webhook = os.environ.get("ALERT_WEBHOOK_URL")
    if webhook:
        # "text" is read by Slack, "content" by Discord.
        body = json.dumps({"text": message, "content": message}).encode()
        request = urllib.request.Request(webhook, data=body, headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(request, timeout=10)
        except Exception as exc:  # an alert must never hide the original failure
            log.warning("could not send the failure alert: %s", exc)


def pipeline_task(task_id: str, command: str) -> BashOperator:
    """A task that runs `python -m ingestion.<command>` in the pipeline's virtualenv."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"{PIPELINE_PYTHON} -m ingestion.{command}",
        cwd=PROJECT_DIR,
        skip_on_exit_code=None,  # any non-zero exit code is a failure, never a skip
    )


with DAG(
    dag_id="aq_daily_pipeline",
    description="Daily air quality + weather for 20 Indian cities: Open-Meteo -> warehouse -> dbt",
    schedule=CronTriggerTimetable("30 6 * * *", timezone=IST, interval=timedelta(days=1)),
    start_date=pendulum.datetime(2026, 11, 25, tz=IST),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": 2.0,
        "max_retry_delay": timedelta(minutes=30),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": notify_failure,
    },
    params={
        "target_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Optional YYYY-MM-DD to process instead of the run's own day.",
        )
    },
    tags=["air-quality", "weather", "dbt"],
    doc_md=__doc__,
) as dag:
    target_date = resolve_target_date()

    extract_air_quality = pipeline_task(
        "extract_air_quality", f"extract --source air_quality --date {TARGET_DATE}"
    )
    extract_weather = pipeline_task("extract_weather", f"extract --source weather --date {TARGET_DATE}")
    load_raw = pipeline_task("load_raw", f"load --date {TARGET_DATE}")
    dbt_source_freshness = pipeline_task("dbt_source_freshness", "run_dbt source freshness")
    dbt_build = pipeline_task("dbt_build", "run_dbt build")
    check_row_counts = pipeline_task("check_row_counts", f"checks --date {TARGET_DATE}")

    target_date >> [extract_air_quality, extract_weather] >> load_raw
    load_raw >> dbt_source_freshness >> dbt_build >> check_row_counts
