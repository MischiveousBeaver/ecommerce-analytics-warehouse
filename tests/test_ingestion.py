"""Integration tests: landing files -> raw -> staging / quarantine -> audit, on a real PostgreSQL."""
from datetime import timedelta

import pytest

from src.batch_pipeline.batch_components import WatermarkGapError, get_connection, ingest_table
from src.simulator.replay import TABLES, replay_bounds

pytestmark = pytest.mark.integration


def scalar(sql, *params):
    with get_connection() as connection, connection.cursor() as cursor:
        cursor.execute(sql, params)
        return cursor.fetchone()[0]


def table_counts():
    return {t: (scalar(f"SELECT count(*) FROM raw.{t}"), scalar(f"SELECT count(*) FROM staging.{t}")) for t in TABLES}


def new_run(name="test"):
    from src.batch_pipeline.batch_components import PipelineAudit
    return PipelineAudit.start_run(name)


def load_day(day, run_id, force=False):
    return [ingest_table(table, day, run_id, force=force) for table in TABLES]


def test_a_day_loads_and_every_row_is_accounted_for(clean_database, landing, sample_events):
    first, _ = replay_bounds(sample_events)
    run_id = new_run()
    loads = load_day(first, run_id)

    for load in loads:
        assert load["records_extracted"] == load["records_loaded"] + load["records_rejected"] + load["records_skipped"]
    geo = next(load for load in loads if load["table"] == "geolocation")
    assert geo["records_rejected"] > 0          # the points outside Brazil
    assert geo["records_skipped"] > 0           # the source's duplicate points
    assert scalar("SELECT count(*) FROM raw.geolocation") == geo["records_extracted"]
    assert scalar("SELECT count(*) FROM staging.geolocation") == geo["records_loaded"]
    assert scalar("SELECT count(*) FROM quarantine.rejected_records "
                  "WHERE error_message = 'coordinates outside Brazil'") > 0
    assert scalar("SELECT count(*) FROM audit.table_loads WHERE run_id = %s", run_id) == len(TABLES)


def test_rerunning_a_day_changes_nothing(clean_database, landing, sample_events):
    first, _ = replay_bounds(sample_events)
    load_day(first, new_run())
    counts = table_counts()
    quarantined = scalar("SELECT count(*) FROM quarantine.rejected_records")

    rerun = load_day(first, new_run(), force=True)
    assert all(load["records_loaded"] == 0 for load in rerun)
    assert table_counts() == counts
    assert scalar("SELECT count(*) FROM quarantine.rejected_records") == quarantined


def test_an_already_loaded_day_is_skipped(clean_database, landing, sample_events):
    first, _ = replay_bounds(sample_events)
    run_id = new_run()
    load_day(first, run_id)
    assert ingest_table("orders", first, run_id)["status"] == "already_loaded"


def test_a_gap_in_the_history_is_refused(clean_database, landing, sample_events):
    first, _ = replay_bounds(sample_events)
    run_id = new_run()
    load_day(first, run_id)
    with pytest.raises(WatermarkGapError):
        ingest_table("orders", first + timedelta(days=2), run_id)


def test_a_day_that_was_not_replayed_is_refused(clean_database, tmp_path, monkeypatch, sample_events):
    monkeypatch.setenv("OLIST_LANDING_DIR", str(tmp_path / "empty"))
    first, _ = replay_bounds(sample_events)
    with pytest.raises(FileNotFoundError, match="has not been replayed"):
        ingest_table("orders", first, new_run())


def test_full_backfill_of_the_sample(clean_database, tmp_path, monkeypatch, sample_sources):
    from tests.conftest import SAMPLE_DIR
    monkeypatch.setenv("PIPELINE_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("OLIST_SOURCE_DIR", str(SAMPLE_DIR))
    monkeypatch.delenv("OLIST_LANDING_DIR", raising=False)
    from src.batch_pipeline import run_batch

    result = run_batch.run_backfill()
    assert result["status"] == "success"
    assert scalar("SELECT count(DISTINCT order_id) FROM staging.orders") == len(sample_sources["orders"])
    for table in ("order_items", "order_payments", "order_reviews", "customers", "sellers", "products"):
        assert scalar(f"SELECT count(*) FROM staging.{table}") == len(sample_sources[table]), table
    assert scalar("SELECT status FROM audit.pipeline_runs WHERE run_id = %s", result["run_id"]) == "success"
    assert scalar("SELECT count(*) FROM audit.table_loads WHERE records_extracted <> "
                  "records_loaded + records_rejected + records_skipped") == 0
    assert run_batch.next_business_date() is None
    assert run_batch.run_daily()["status"] == "skipped"
