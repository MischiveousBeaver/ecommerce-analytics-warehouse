"""
### olist_backfill

Manual trigger only. Replays and loads a range of business days in one run, then builds dbt.
With no config it continues from the watermarks to the end of the history (Sep 2016 to Oct 2018,
about 786 days, a few minutes). Narrow it with e.g. `{"start_date": "2017-01-01", "end_date": "2017-03-31"}`.

plan_range -> start_run -> replay_range -> ingest_range -> dbt_build, with finish_success / finish_failed.
Days load strictly in order: the ingestion refuses to leave a gap in the history.
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

DBT = "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt"


@dag(
    dag_id="olist_backfill",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "khang", "retries": 0},
    params={
        "start_date": Param(None, type=["null", "string"], format="date",
                            description="First business date (empty = the day after the watermark)"),
        "end_date": Param(None, type=["null", "string"], format="date",
                          description="Last business date (empty = end of the history)"),
        "run_dbt": Param(True, type="boolean", description="Build the warehouse and marts afterwards"),
    },
    tags=["olist", "batch", "backfill"],
    doc_md=__doc__,
)
def olist_backfill():

    @task
    def plan_range() -> dict:
        from datetime import date

        from src.batch_pipeline.run_batch import history_bounds, next_business_date
        params = get_current_context()["params"]
        first, last = history_bounds()
        start = (date.fromisoformat(params["start_date"]) if params.get("start_date")
                 else next_business_date() or first)
        end = min(date.fromisoformat(params["end_date"]) if params.get("end_date") else last, last)
        if start > end:
            raise AirflowSkipException(f"Nothing to load: {start} is after {end}")
        return {"start": start.isoformat(), "end": end.isoformat()}

    @task
    def start_run(plan: dict) -> str:
        from datetime import date

        from src.batch_pipeline.run_batch import start_run
        return start_run("olist_backfill", date.fromisoformat(plan["start"]), date.fromisoformat(plan["end"]))

    @task
    def replay_range(plan: dict) -> dict:
        from datetime import date

        from src.batch_pipeline.run_batch import replay_range
        manifests = replay_range(date.fromisoformat(plan["start"]), date.fromisoformat(plan["end"]))
        return {"days": len(manifests)}

    @task(execution_timeout=timedelta(hours=1))
    def ingest_range(plan: dict, audit_run_id: str) -> dict:
        from datetime import date
        from datetime import timedelta as one

        from src.batch_pipeline.batch_components import get_connection
        from src.batch_pipeline.run_batch import ingest_day
        day, end, days = date.fromisoformat(plan["start"]), date.fromisoformat(plan["end"]), 0
        with get_connection() as connection:          # one connection for the whole range
            while day <= end:
                ingest_day(day, audit_run_id, connection)
                day, days = day + one(days=1), days + 1
        return {"days_loaded": days}

    @task.short_circuit
    def dbt_requested() -> bool:
        return bool(get_current_context()["params"]["run_dbt"])

    @task(trigger_rule="all_success")
    def finish_success(audit_run_id: str) -> None:
        from src.batch_pipeline.run_batch import finish_run
        finish_run(audit_run_id, "success")

    @task(trigger_rule="one_failed")
    def finish_failed(audit_run_id: str) -> None:
        from src.batch_pipeline.run_batch import finish_run
        finish_run(audit_run_id, "failed", "an Airflow task failed, see its log")

    dbt_build = BashOperator(task_id="dbt_build", bash_command=f"{DBT} build")

    plan = plan_range()
    audit_run_id = start_run(plan)
    replayed = replay_range(plan)
    audit_run_id >> replayed
    loaded = ingest_range(plan, audit_run_id)
    replayed >> loaded

    loaded >> dbt_requested() >> dbt_build
    [replayed, loaded] >> finish_success(audit_run_id)
    [replayed, loaded] >> finish_failed(audit_run_id)


olist_backfill()
