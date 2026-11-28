"""Runner for the Olist batch pipeline. Airflow tasks and the CLI call the same functions.

    python -m src.batch_pipeline.run_batch daily                    # next unloaded business date
    python -m src.batch_pipeline.run_batch daily --date 2017-03-01  # one specific date
    python -m src.batch_pipeline.run_batch backfill                 # the whole history
    python -m src.batch_pipeline.run_batch backfill --start 2017-01-01 --end 2017-03-31
    python -m src.batch_pipeline.run_batch status                   # watermarks and recent runs

The daily run follows a simulated clock: every run loads the business date after the
last one loaded, so the warehouse grows one Olist day at a time, like it would in production.
"""
from __future__ import annotations

import argparse
import logging
from datetime import date, timedelta

from src.batch_pipeline.batch_components import (
    PipelineAudit,
    get_connection,
    get_watermarks,
    ingest_table,
)
from src.simulator.replay import TABLES, load_events, replay, replay_bounds

logger = logging.getLogger(__name__)


# ---------- building blocks (each one is an Airflow task) ----------

def start_run(pipeline_name: str, date_from: date | None = None, date_to: date | None = None) -> str:
    return PipelineAudit.start_run(pipeline_name, date_from, date_to)


def finish_run(run_id: str, status: str, error_message: str | None = None) -> None:
    PipelineAudit.finish_run(run_id, status, error_message)


def history_bounds() -> tuple[date, date]:
    """First and last business date the replay can produce."""
    return replay_bounds(load_events())


def next_business_date() -> date | None:
    """The day after the oldest table watermark; None once the whole history is loaded."""
    first, last = history_bounds()
    watermarks = get_watermarks()
    if any(table not in watermarks for table in TABLES):
        return first
    candidate = min(watermarks[table] for table in TABLES) + timedelta(days=1)
    return candidate if candidate <= last else None


def replay_day(business_date: date) -> dict:
    return replay(business_date, business_date)


def replay_range(start: date, end: date) -> dict:
    return replay(start, end)


def ingest_day(business_date: date, run_id: str, connection=None) -> list[dict]:
    """All 9 tables for one business date, on one connection (each table in its own transaction)."""
    if connection is None:
        with get_connection() as own_connection:
            return ingest_day(business_date, run_id, own_connection)
    return [ingest_table(table, business_date, run_id, connection=connection) for table in TABLES]


def _days(start: date, end: date):
    day = start
    while day <= end:
        yield day
        day += timedelta(days=1)


# ---------- complete runs (used by the CLI) ----------

def run_daily(business_date: date | None = None) -> dict:
    business_date = business_date or next_business_date()
    if business_date is None:
        logger.info("Nothing to do: the whole Olist history is already loaded")
        return {"status": "skipped"}
    run_id = start_run("olist_daily", business_date, business_date)
    try:
        replay_day(business_date)
        loads = ingest_day(business_date, run_id)
    except Exception as error:
        finish_run(run_id, "failed", f"{type(error).__name__}: {error}")
        raise
    finish_run(run_id, "success")
    return {"status": "success", "run_id": run_id, "business_date": business_date.isoformat(), "loads": loads}


def run_backfill(start: date | None = None, end: date | None = None) -> dict:
    first, last = history_bounds()
    start = start or next_business_date() or first
    end = min(end or last, last)
    if start > end:
        logger.info("Nothing to backfill: start %s is after end %s", start, end)
        return {"status": "skipped"}
    run_id = start_run("olist_backfill", start, end)
    try:
        replay_range(start, end)
        with get_connection() as connection:
            for day in _days(start, end):
                ingest_day(day, run_id, connection)
    except Exception as error:
        finish_run(run_id, "failed", f"{type(error).__name__}: {error}")
        raise
    finish_run(run_id, "success")
    return {"status": "success", "run_id": run_id, "start": start.isoformat(), "end": end.isoformat()}


def print_status() -> None:
    first, last = history_bounds()
    print(f"History: {first} to {last}")
    watermarks = get_watermarks()
    for table in TABLES:
        print(f"  {table:22s} loaded up to {watermarks.get(table, '-')}")
    with get_connection() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT pipeline_name, status, business_date_from, business_date_to, records_extracted, "
                       "records_loaded, records_rejected, records_skipped, started_at "
                       "FROM audit.pipeline_runs ORDER BY started_at DESC LIMIT 5")
        print("Recent runs:")
        for row in cursor.fetchall():
            print("  ", *row)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Olist batch pipeline")
    parser.add_argument("mode", choices=["daily", "backfill", "status"])
    parser.add_argument("--date", type=date.fromisoformat, help="daily: load this business date")
    parser.add_argument("--start", type=date.fromisoformat, help="backfill: first business date")
    parser.add_argument("--end", type=date.fromisoformat, help="backfill: last business date")
    args = parser.parse_args()

    if args.mode == "daily":
        result = run_daily(args.date)
    elif args.mode == "backfill":
        result = run_backfill(args.start, args.end)
    else:
        print_status()
        return
    logger.info("Result: %s", {k: v for k, v in result.items() if k != "loads"})


if __name__ == "__main__":
    main()
