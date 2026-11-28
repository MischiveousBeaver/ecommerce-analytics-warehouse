"""
### olist_daily

Loads the next Olist business day, one day per run (a simulated clock: the run after
2017-03-14 loads 2017-03-15, whatever today's real date is).

1. `plan_day` picks the day after the oldest table watermark; skips the run once the whole history is loaded
2. `start_run` opens a row in `audit.pipeline_runs`
3. `replay` writes that day's landing files (data/landing/dt=YYYY-MM-DD/)
4. `ingest` runs once per table in parallel (dynamic task mapping): landing -> raw -> staging / quarantine
5. `dbt_build` rebuilds the warehouse and marts incrementally and runs every test
6. `finish_success` / `finish_failed` close the audit row; exactly one of them runs

A dbt failure does not mark the ingest as failed: the day still landed in staging. Catch up on
history with `olist_backfill` first; this DAG then keeps going one day at a time.
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowSkipException

DBT = "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt"


@dag(
    dag_id="olist_daily",
    schedule="30 1 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,              # the simulated clock decides the business date, not the run date
    max_active_runs=1,          # two runs at once would race for the same business date
    default_args={"owner": "khang", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["olist", "batch"],
    doc_md=__doc__,
)
def olist_daily():
    # Imports live inside the tasks: the scheduler parses this file every few seconds and the
    # pipeline modules read .env and import pandas when loaded.

    @task
    def plan_day() -> str:
        from src.batch_pipeline.run_batch import next_business_date
        business_date = next_business_date()
        if business_date is None:
            raise AirflowSkipException("The whole Olist history is already loaded")
        return business_date.isoformat()

    @task
    def start_run(business_date: str) -> str:
        from datetime import date

        from src.batch_pipeline.run_batch import start_run
        day = date.fromisoformat(business_date)
        return start_run("olist_daily", day, day)

    @task
    def replay(business_date: str) -> list[str]:
        """Write the day's landing files; returns the tables to ingest."""
        from datetime import date

        from src.batch_pipeline.run_batch import replay_day
        from src.simulator.replay import TABLES
        replay_day(date.fromisoformat(business_date))
        return list(TABLES)

    @task(max_active_tis_per_dagrun=9)
    def ingest(table: str, business_date: str, audit_run_id: str) -> dict:
        from datetime import date

        from src.batch_pipeline.batch_components import ingest_table
        return ingest_table(table, date.fromisoformat(business_date), audit_run_id)

    @task(trigger_rule="all_success")
    def finish_success(audit_run_id: str) -> None:
        from src.batch_pipeline.run_batch import finish_run
        finish_run(audit_run_id, "success")

    @task(trigger_rule="one_failed")
    def finish_failed(audit_run_id: str) -> None:
        from src.batch_pipeline.run_batch import finish_run
        finish_run(audit_run_id, "failed", "an Airflow task failed, see its log")

    dbt_build = BashOperator(task_id="dbt_build", bash_command=f"{DBT} build")

    business_date = plan_day()
    audit_run_id = start_run(business_date)
    tables = replay(business_date)
    audit_run_id >> tables
    loads = ingest.partial(business_date=business_date, audit_run_id=audit_run_id).expand(table=tables)

    loads >> dbt_build
    [tables, loads] >> finish_success(audit_run_id)
    [tables, loads] >> finish_failed(audit_run_id)


olist_daily()
