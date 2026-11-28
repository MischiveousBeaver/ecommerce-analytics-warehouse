"""Shared fixtures. Unit tests need nothing; integration tests need a PostgreSQL reachable with
the POSTGRES_* env vars (a .env works) and a user allowed to create databases. They create a
throwaway `olist_test` database and drop it afterwards, so a dev database is never touched."""
import os
from pathlib import Path

import psycopg2
import pytest

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = ROOT / "tests" / "fixtures" / "olist_sample"
TEST_DB = "olist_test"


@pytest.fixture(scope="session")
def sample_sources():
    from src.simulator.replay import load_sources
    return load_sources(SAMPLE_DIR)


@pytest.fixture(scope="session")
def sample_events(sample_sources):
    from src.simulator.replay import build_events
    return build_events(sample_sources)


@pytest.fixture(scope="session")
def test_database():
    from src.batch_pipeline.batch_components import db_settings

    settings = db_settings()
    admin = {**settings, "dbname": os.getenv("POSTGRES_ADMIN_DB", "postgres")}
    try:
        connection = psycopg2.connect(**admin, connect_timeout=5)
    except psycopg2.OperationalError as error:
        pytest.skip(f"no PostgreSQL available for integration tests: {error}")
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        cursor.execute(f"CREATE DATABASE {TEST_DB}")

    previous = os.environ.get("POSTGRES_DB")
    os.environ["POSTGRES_DB"] = TEST_DB
    with psycopg2.connect(**{**settings, "dbname": TEST_DB}) as ddl, ddl.cursor() as cursor:
        cursor.execute((ROOT / "SQL" / "database_and_schema.sql").read_text())
    yield TEST_DB

    if previous is None:
        os.environ.pop("POSTGRES_DB", None)
    else:
        os.environ["POSTGRES_DB"] = previous
    with connection.cursor() as cursor:
        cursor.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
    connection.close()


@pytest.fixture
def clean_database(test_database):
    """Empty every pipeline table before the test."""
    from src.batch_pipeline.batch_components import get_connection

    with get_connection() as connection, connection.cursor() as cursor:
        cursor.execute("""
            SELECT string_agg(format('%I.%I', schemaname, tablename), ', ')
            FROM pg_tables WHERE schemaname IN ('raw', 'staging', 'quarantine', 'audit')""")
        cursor.execute(f"TRUNCATE {cursor.fetchone()[0]} RESTART IDENTITY CASCADE")
    return test_database


@pytest.fixture(scope="session")
def replayed(tmp_path_factory, sample_events):
    """The whole sample replayed once into a temporary landing folder: (folder, manifests)."""
    from src.simulator.replay import replay_bounds, write_partitions

    folder = tmp_path_factory.mktemp("landing")
    first, last = replay_bounds(sample_events)
    return folder, write_partitions(sample_events, folder, first, last)


@pytest.fixture
def landing(replayed, monkeypatch):
    """Point the ingestion at the replayed sample (read-only, shared by tests)."""
    folder, _ = replayed
    monkeypatch.setenv("OLIST_LANDING_DIR", str(folder))
    return folder
