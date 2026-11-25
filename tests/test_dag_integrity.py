"""DAG checks. They need Airflow installed, so they run in CI (Linux); without Airflow they
are skipped. The DagBag test also needs Linux (Airflow's DAG parser uses fcntl)."""

import importlib.util
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAG_FILE = Path(__file__).resolve().parent.parent / "dags" / "aq_daily_pipeline.py"


@pytest.fixture(scope="module")
def dag_module():
    spec = importlib.util.spec_from_file_location("aq_daily_pipeline", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def dag(dag_module):
    return dag_module.dag


def test_dag_folder_has_no_import_errors():
    pytest.importorskip("fcntl", reason="Airflow's DagBag only runs on Linux/macOS")
    from airflow.dag_processing.dagbag import DagBag

    dagbag = DagBag(dag_folder=str(DAG_FILE.parent))
    assert dagbag.import_errors == {}
    assert "aq_daily_pipeline" in dagbag.dag_ids


def test_tasks_and_order(dag):
    assert sorted(dag.task_ids) == sorted(
        [
            "resolve_target_date",
            "extract_air_quality",
            "extract_weather",
            "load_raw",
            "dbt_source_freshness",
            "dbt_build",
            "check_row_counts",
        ]
    )
    t = dag.task_dict
    assert t["resolve_target_date"].downstream_task_ids == {"extract_air_quality", "extract_weather"}
    assert t["extract_air_quality"].downstream_task_ids == {"load_raw"}
    assert t["extract_weather"].downstream_task_ids == {"load_raw"}
    assert t["load_raw"].downstream_task_ids == {"dbt_source_freshness"}
    assert t["dbt_source_freshness"].downstream_task_ids == {"dbt_build"}
    assert t["dbt_build"].downstream_task_ids == {"check_row_counts"}


def test_schedule_is_0630_ist_daily_with_catchup(dag):
    timetable = dag.timetable
    assert timetable.expression == "30 6 * * *"
    assert getattr(timetable.timezone, "name", timetable.timezone) == "Asia/Kolkata"
    assert timetable.interval == timedelta(days=1)
    assert dag.catchup is True
    assert dag.max_active_runs == 1


def test_every_task_retries_with_backoff(dag):
    for task in dag.tasks:
        assert task.retries == 3, task.task_id
        assert task.retry_exponential_backoff == 2.0
        assert task.on_failure_callback


def test_tasks_call_the_pipeline_cli(dag):
    load = dag.task_dict["load_raw"].bash_command
    assert "-m ingestion.load --date {{ ti.xcom_pull(task_ids='resolve_target_date') }}" in load
    assert "run_dbt build" in dag.task_dict["dbt_build"].bash_command


def test_target_date_rules(dag_module):
    compute = dag_module.compute_target_date
    run_after = datetime(2026, 11, 25, 1, 0, tzinfo=UTC)  # 06:30 IST

    # an explicit target_date param wins
    assert compute("2026-01-05", None, run_after) == "2026-01-05"
    # scheduled run: the data interval starts 06:30 IST the previous day (01:00 UTC)
    assert compute(None, datetime(2026, 11, 24, 1, 0, tzinfo=UTC), run_after) == "2026-11-24"
    # 20:00 UTC is already the next day in IST: the IST date is used, not the UTC one
    assert compute(None, datetime(2026, 11, 24, 20, 0, tzinfo=UTC), run_after) == "2026-11-25"
    # manual run without a logical date: the day before it was triggered (IST)
    assert compute(None, None, datetime(2026, 11, 25, 12, 0, tzinfo=UTC)) == "2026-11-24"
