"""Ingestion for the Olist pipeline: landing file -> raw -> validate -> staging / quarantine -> audit.

One call to `ingest_table(table, business_date, run_id)` loads one landing file in one
transaction, so a table/day either lands completely (raw, staging, quarantine, audit row,
watermark) or not at all. Every row read is accounted for:

    records_extracted = records_loaded + records_rejected + records_skipped

  loaded    new rows written to staging
  rejected  rows that failed validation, stored in quarantine.rejected_records with the reason
  skipped   valid rows staging already had (a rerun, or the source repeating itself)
"""
from __future__ import annotations

import hashlib
import io
import json
import logging
import os
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import psycopg2
from dotenv import load_dotenv
from psycopg2.extras import execute_values

from src.simulator.replay import SOURCE_COLUMNS, TABLES, day_dir, landing_dir

load_dotenv()
logger = logging.getLogger(__name__)

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"
ORDER_STATUSES = {"created", "approved", "invoiced", "processing", "shipped", "delivered", "canceled", "unavailable"}
PAYMENT_TYPES = {"credit_card", "boleto", "voucher", "debit_card", "not_defined"}
BRAZIL_STATES = {"AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA", "PB", "PR",
                 "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO"}
# Brazil's bounding box with a small margin; a point outside it cannot belong to a Brazilian zip code
BRAZIL_LAT = (-34.0, 5.5)
BRAZIL_LNG = (-74.5, -34.5)
RAW_LINEAGE = ["_business_date", "_source_file", "_run_id"]


# ---------- database ----------

def db_settings() -> dict:
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "user": os.getenv("POSTGRES_USER", "postgres"),
        "password": os.getenv("POSTGRES_PASSWORD", ""),
        "dbname": os.getenv("POSTGRES_DB", "olist"),
    }


@contextmanager
def get_connection():
    """A connection that commits on success and rolls back on any error.

    synchronous_commit=off: a commit returns before its WAL record is flushed to disk. A crash can
    then lose the last few committed table loads, but each load is one transaction that includes its
    watermark, so they are lost whole and the next run simply reloads those days (loads are
    idempotent). In exchange, a backfill of ~7,000 small table loads runs several times faster.
    """
    connection = psycopg2.connect(**db_settings(), connect_timeout=10, application_name="olist-pipeline",
                                  options="-c synchronous_commit=off")
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def copy_frame(cursor, frame: pd.DataFrame, target: str, columns: list[str]) -> None:
    """Bulk-load a DataFrame with COPY (empty cells become NULL)."""
    if frame.empty:
        return
    buffer = io.StringIO()
    frame[columns].to_csv(buffer, index=False, header=False, date_format=TIMESTAMP_FORMAT, na_rep="")
    buffer.seek(0)
    cursor.copy_expert(f"COPY {target} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv, NULL '')", buffer)


# ---------- validation ----------

@dataclass(frozen=True)
class Field:
    """One landing column and the type it must parse as.

    kind: id (32 lowercase hex), text, text_opt, int, int_opt, money, float, timestamp,
    timestamp_opt, date, zip (5 digits), state (Brazilian UF), enum.
    """
    name: str
    kind: str
    minimum: float | None = None
    maximum: float | None = None
    allowed: frozenset = frozenset()


@dataclass(frozen=True)
class TableSpec:
    name: str
    fields: tuple[Field, ...]
    key: tuple[str, ...]                                  # staging primary key
    row_rules: tuple[Callable, ...] = field(default=())   # typed frame -> [(failed_mask, message)]


def _answer_after_creation(typed: pd.DataFrame):
    return [(typed["review_answer_timestamp"] < typed["review_creation_date"], "review answered before it was created")]


def _inside_brazil(typed: pd.DataFrame):
    lat, lng = typed["geolocation_lat"], typed["geolocation_lng"]
    outside = ~(lat.between(*BRAZIL_LAT) & lng.between(*BRAZIL_LNG))
    return [(outside & lat.notna() & lng.notna(), "coordinates outside Brazil")]


SPECS = {
    "orders": TableSpec("orders", (
        Field("order_id", "id"), Field("customer_id", "id"),
        Field("order_status", "enum", allowed=frozenset(ORDER_STATUSES)),
        Field("order_purchase_timestamp", "timestamp"), Field("order_approved_at", "timestamp_opt"),
        Field("order_delivered_carrier_date", "timestamp_opt"), Field("order_delivered_customer_date", "timestamp_opt"),
        Field("order_estimated_delivery_date", "date"),
    ), key=("order_id", "effective_date")),
    "order_items": TableSpec("order_items", (
        Field("order_id", "id"), Field("order_item_id", "int", minimum=1), Field("product_id", "id"),
        Field("seller_id", "id"), Field("shipping_limit_date", "timestamp"),
        Field("price", "money", minimum=0.01), Field("freight_value", "money", minimum=0),
    ), key=("order_id", "order_item_id")),
    "order_payments": TableSpec("order_payments", (
        Field("order_id", "id"), Field("payment_sequential", "int", minimum=1),
        Field("payment_type", "enum", allowed=frozenset(PAYMENT_TYPES)),
        Field("payment_installments", "int", minimum=0), Field("payment_value", "money", minimum=0),
    ), key=("order_id", "payment_sequential")),
    "order_reviews": TableSpec("order_reviews", (
        Field("review_id", "id"), Field("order_id", "id"), Field("review_score", "int", minimum=1, maximum=5),
        Field("review_comment_title", "text_opt"), Field("review_comment_message", "text_opt"),
        Field("review_creation_date", "timestamp"), Field("review_answer_timestamp", "timestamp"),
    ), key=("review_id", "order_id"), row_rules=(_answer_after_creation,)),
    "customers": TableSpec("customers", (
        Field("customer_id", "id"), Field("customer_unique_id", "id"), Field("customer_zip_code_prefix", "zip"),
        Field("customer_city", "text"), Field("customer_state", "state"),
    ), key=("customer_id",)),
    "sellers": TableSpec("sellers", (
        Field("seller_id", "id"), Field("seller_zip_code_prefix", "zip"), Field("seller_city", "text"),
        Field("seller_state", "state"),
    ), key=("seller_id",)),
    "products": TableSpec("products", (
        Field("product_id", "id"), Field("product_category_name", "text_opt"),
        Field("product_name_lenght", "int_opt", minimum=0), Field("product_description_lenght", "int_opt", minimum=0),
        Field("product_photos_qty", "int_opt", minimum=0), Field("product_weight_g", "int_opt", minimum=0),
        Field("product_length_cm", "int_opt", minimum=0), Field("product_height_cm", "int_opt", minimum=0),
        Field("product_width_cm", "int_opt", minimum=0),
    ), key=("product_id",)),
    "geolocation": TableSpec("geolocation", (
        Field("geolocation_zip_code_prefix", "zip"), Field("geolocation_lat", "float"),
        Field("geolocation_lng", "float"), Field("geolocation_city", "text"), Field("geolocation_state", "state"),
    ), key=("geo_hash",), row_rules=(_inside_brazil,)),
    "category_translation": TableSpec("category_translation", (
        Field("product_category_name", "text"), Field("product_category_name_english", "text"),
    ), key=("product_category_name",)),
}
assert set(SPECS) == set(TABLES), "every replayed table needs a validation spec"


@dataclass
class ValidationResult:
    valid: pd.DataFrame        # typed columns, ready for staging
    rejected: pd.DataFrame     # the original text row plus `_reason`


def _parse(values: pd.Series, spec: Field) -> tuple[pd.Series, pd.Series, str]:
    """Return (typed values, failed mask, failure message) for one column."""
    empty = values.eq("")
    if spec.kind == "id":
        return values, ~values.str.fullmatch(r"[0-9a-f]{32}"), "not a 32-character id"
    if spec.kind == "text":
        return values, empty, "is empty"
    if spec.kind == "text_opt":
        return values.mask(empty), pd.Series(False, index=values.index), ""
    if spec.kind == "zip":
        return values, ~values.str.fullmatch(r"\d{5}"), "not a 5-digit zip prefix"
    if spec.kind == "state":
        return values, ~values.isin(BRAZIL_STATES), "not a Brazilian state"
    if spec.kind == "enum":
        return values, ~values.isin(spec.allowed), f"not one of {sorted(spec.allowed)}"
    if spec.kind in ("int", "int_opt", "money", "float"):
        numbers = pd.to_numeric(values, errors="coerce")
        unparsable = numbers.isna() & ~empty
        if spec.kind in ("int", "int_opt"):
            unparsable |= numbers.notna() & (numbers % 1 != 0)
            numbers = numbers.where(~unparsable).astype("Int64")
        elif spec.kind == "money":
            numbers = numbers.round(2)
        failed = unparsable | (empty if spec.kind != "int_opt" else False)
        return numbers, failed, "not a valid number"
    if spec.kind in ("timestamp", "timestamp_opt", "date"):
        parsed = pd.to_datetime(values, format=TIMESTAMP_FORMAT, errors="coerce")
        parsed = parsed.fillna(pd.to_datetime(values, format="%Y-%m-%d", errors="coerce"))
        failed = parsed.isna() & ~empty if spec.kind == "timestamp_opt" else parsed.isna()
        if spec.kind == "date":
            parsed = parsed.dt.date
        return parsed, failed, "not a valid date/time"
    raise ValueError(f"unknown field kind {spec.kind}")


def validate(table: str, frame: pd.DataFrame) -> ValidationResult:
    """Type every column and collect every reason a row fails (vectorised, fine for 1M rows)."""
    spec = SPECS[table]
    if frame.empty:
        empty = pd.DataFrame(columns=[column.name for column in spec.fields])
        return ValidationResult(valid=empty, rejected=frame.assign(_reason=""))
    reasons = pd.Series("", index=frame.index, dtype="object")

    def flag(failed: pd.Series, message: str) -> None:
        nonlocal reasons
        failed = failed.fillna(False).astype(bool)
        if failed.any():
            reasons = reasons.mask(failed, reasons + message + "; ")

    typed = {}
    for column in spec.fields:
        values, failed, message = _parse(frame[column.name].astype(object), column)
        flag(failed, f"{column.name} {message}")
        if column.minimum is not None:
            flag(values.notna() & (values.astype("float64") < column.minimum), f"{column.name} below {column.minimum}")
        if column.maximum is not None:
            flag(values.notna() & (values.astype("float64") > column.maximum), f"{column.name} above {column.maximum}")
        typed[column.name] = values

    typed_frame = pd.DataFrame(typed, index=frame.index)
    for rule in spec.row_rules:
        for failed, message in rule(typed_frame):
            flag(failed, message)

    ok = reasons.eq("")
    rejected = frame.loc[~ok].assign(_reason=reasons[~ok].str.rstrip("; "))
    return ValidationResult(valid=typed_frame.loc[ok], rejected=rejected)


def geo_hash(frame: pd.DataFrame) -> pd.Series:
    """md5 of the five original text values: identical points get the same key."""
    columns = SOURCE_COLUMNS["geolocation"]
    joined = frame[columns[0]].astype(str)
    for column in columns[1:]:
        joined = joined + "|" + frame[column].astype(str)
    return joined.map(lambda text: hashlib.md5(text.encode("utf-8")).hexdigest())


def to_staging_rows(table: str, original: pd.DataFrame, valid: pd.DataFrame, business_date: date,
                    run_id: str) -> pd.DataFrame:
    """Add the staging-only columns: version date for orders, geo_hash for geolocation, lineage."""
    rows = valid.copy()
    if table == "orders":
        rows["effective_date"] = business_date
    else:
        rows["business_date"] = business_date
    if table == "geolocation":
        rows.insert(0, "geo_hash", geo_hash(original.loc[valid.index]))
    rows["run_id"] = run_id
    return rows


# ---------- audit ----------

class PipelineAudit:
    """audit.pipeline_runs: one row per pipeline run; its counts are the sum of its table loads."""

    @staticmethod
    def start_run(pipeline_name: str, date_from: date | None = None, date_to: date | None = None) -> str:
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO audit.pipeline_runs (pipeline_name, business_date_from, business_date_to) "
                "VALUES (%s, %s, %s) RETURNING run_id", (pipeline_name, date_from, date_to))
            run_id = str(cursor.fetchone()[0])
        logger.info("Started run %s (%s, %s to %s)", run_id, pipeline_name, date_from, date_to)
        return run_id

    @staticmethod
    def finish_run(run_id: str, status: str, error_message: str | None = None) -> None:
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE audit.pipeline_runs r
                SET status = %s, finished_at = now(), error_message = %s,
                    records_extracted = t.extracted, records_loaded = t.loaded,
                    records_rejected = t.rejected, records_skipped = t.skipped
                FROM (
                    SELECT coalesce(sum(records_extracted), 0) AS extracted, coalesce(sum(records_loaded), 0) AS loaded,
                           coalesce(sum(records_rejected), 0) AS rejected, coalesce(sum(records_skipped), 0) AS skipped
                    FROM audit.table_loads WHERE run_id = %s
                ) t
                WHERE r.run_id = %s
                """, (status, error_message, run_id, run_id))
        logger.info("Finished run %s: %s", run_id, status)


def get_watermarks() -> dict[str, date]:
    with get_connection() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT table_name, last_business_date FROM audit.load_watermarks")
        return dict(cursor.fetchall())


def first_landing_date(landing: Path) -> date | None:
    days = sorted(p.name[3:] for p in Path(landing).glob("dt=*") if (p / "_manifest.json").exists())
    return date.fromisoformat(days[0]) if days else None


class WatermarkGapError(RuntimeError):
    """Loading this day would leave a hole in the history."""


# ---------- loading ----------

def read_landing(table: str, business_date: date, landing: Path) -> tuple[pd.DataFrame, str | None]:
    """The day's file for a table (empty frame when nothing happened that day)."""
    folder = day_dir(landing, business_date)
    manifest_path = folder / "_manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"{business_date} has not been replayed yet (no {manifest_path})")
    expected_rows = json.loads(manifest_path.read_text())["tables"].get(table, 0)
    path = folder / f"{table}.csv"
    if not path.exists():
        frame = pd.DataFrame(columns=SOURCE_COLUMNS[table], dtype=object)
        source_file = None
    else:
        # object (plain Python str) rather than pandas 3's Arrow strings: much less overhead on the
        # thousands of tiny daily files, and identical behaviour on pandas 2 (the Airflow image)
        frame = pd.read_csv(path, dtype=object, keep_default_na=False)
        source_file = str(path.relative_to(Path(landing).parent)) if Path(landing).parent in path.parents else str(path)
    if len(frame) != expected_rows:
        raise ValueError(f"{path}: {len(frame)} rows but the manifest says {expected_rows}")
    return frame, source_file


def _quarantine(cursor, table: str, rejected: pd.DataFrame, business_date: date, run_id: str) -> None:
    if rejected.empty:
        return
    rows = []
    for record, reason in zip(rejected[SOURCE_COLUMNS[table]].to_dict("records"), rejected["_reason"], strict=True):
        payload = json.dumps(record, sort_keys=True, ensure_ascii=False)
        rows.append((run_id, table, business_date, payload, hashlib.md5(payload.encode()).hexdigest(), reason))
    execute_values(cursor,
                   "INSERT INTO quarantine.rejected_records "
                   "(run_id, table_name, business_date, record, record_hash, error_message) VALUES %s "
                   "ON CONFLICT (table_name, record_hash) DO NOTHING", rows)


def ingest_table(table: str, business_date: date, run_id: str, landing: Path | None = None,
                 force: bool = False, connection=None) -> dict:
    """Load one table's landing file for one business date, atomically."""
    landing = Path(landing or landing_dir())
    if connection is None:
        with get_connection() as own_connection:
            return ingest_table(table, business_date, run_id, landing, force, own_connection)

    with connection.cursor() as cursor:
        cursor.execute("SELECT last_business_date FROM audit.load_watermarks WHERE table_name = %s FOR UPDATE",
                       (table,))
        found = cursor.fetchone()
        watermark = found[0] if found else None
        if watermark is not None and watermark >= business_date and not force:
            logger.info("%s %s already loaded (watermark %s), skipping", table, business_date, watermark)
            connection.rollback()       # release the watermark row lock
            return {"table": table, "business_date": business_date.isoformat(), "status": "already_loaded"}
        expected = watermark + timedelta(days=1) if watermark else first_landing_date(landing)
        if not force and expected is not None and business_date != expected:
            raise WatermarkGapError(f"{table}: next day to load is {expected}, not {business_date}")

        frame, source_file = read_landing(table, business_date, landing)
        columns = SOURCE_COLUMNS[table]

        # raw: replace this day's partition, so a rerun never doubles it
        cursor.execute(f"DELETE FROM raw.{table} WHERE _business_date = %s", (business_date,))
        copy_frame(cursor, frame.assign(_business_date=business_date, _source_file=source_file or "", _run_id=run_id),
                   f"raw.{table}", columns + RAW_LINEAGE)

        result = validate(table, frame)
        loaded = 0
        if not result.valid.empty:
            staged = to_staging_rows(table, frame, result.valid, business_date, run_id)
            staged = staged.drop_duplicates(subset=list(SPECS[table].key))
            staging_columns = list(staged.columns)
            cursor.execute(f"CREATE TEMP TABLE tmp_{table} (LIKE staging.{table} INCLUDING DEFAULTS) ON COMMIT DROP")
            copy_frame(cursor, staged, f"tmp_{table}", staging_columns)
            column_list = ", ".join(staging_columns)
            cursor.execute(f"INSERT INTO staging.{table} ({column_list}) SELECT {column_list} FROM tmp_{table} "
                           f"ON CONFLICT DO NOTHING")
            loaded = cursor.rowcount

        _quarantine(cursor, table, result.rejected, business_date, run_id)

        counts = {"records_extracted": len(frame), "records_loaded": loaded,
                  "records_rejected": len(result.rejected),
                  "records_skipped": len(result.valid) - loaded}
        cursor.execute(
            "INSERT INTO audit.table_loads (run_id, table_name, business_date, source_file, records_extracted, "
            "records_loaded, records_rejected, records_skipped) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (run_id, table_name, business_date) DO UPDATE SET "
            "records_extracted = EXCLUDED.records_extracted, records_loaded = EXCLUDED.records_loaded, "
            "records_rejected = EXCLUDED.records_rejected, records_skipped = EXCLUDED.records_skipped, "
            "loaded_at = now()",
            (run_id, table, business_date, source_file, *counts.values()))
        cursor.execute(
            "INSERT INTO audit.load_watermarks (table_name, last_business_date, last_run_id) VALUES (%s, %s, %s) "
            "ON CONFLICT (table_name) DO UPDATE SET "
            "last_business_date = GREATEST(audit.load_watermarks.last_business_date, EXCLUDED.last_business_date), "
            "last_run_id = EXCLUDED.last_run_id, updated_at = now()",
            (table, business_date, run_id))
    connection.commit()

    if counts["records_extracted"]:
        logger.info("%s %s: extracted=%d loaded=%d rejected=%d skipped=%d", table, business_date, *counts.values())
    return {"table": table, "business_date": business_date.isoformat(), "status": "loaded", **counts}
