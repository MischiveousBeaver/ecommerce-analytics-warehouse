"""Replay simulator: turns Olist's static CSVs into a daily feed.

The public dataset is a snapshot taken after every order finished. A real pipeline never
sees that: on any given day it only knows what has happened so far. This module rebuilds
that view. For business date D it writes data/landing/dt=D/<table>.csv holding exactly
the rows Olist would have produced that day:

  orders        a new VERSION of every order that changed on D. The version placed on the
                purchase date only knows the purchase time and the estimated delivery date;
                approval, carrier hand-off and delivery fill in on later versions. These
                late-arriving updates are what the accumulating snapshot fact absorbs.
  order_items   items of orders placed on D
  order_payments payments of orders placed on D
  order_reviews reviews ANSWERED on D (the score only exists once the customer answers)
  customers     the customer record of each order placed on D (customer_id is per order)
  sellers       sellers whose first sale happened on D
  products      products first sold on D
  geolocation   reference data, released once on the first day
  category_translation  reference data, released once on the first day

Rules for anomalies in the source (they are kept, not fixed):
  - a milestone stamped BEFORE the purchase (166 orders handed to the carrier "before" they were
    bought) becomes known on the purchase date, so no version ever precedes its order
  - a review answered before its order's purchase is released on the purchase date
  - an order's final recorded status (canceled, unavailable, ...) appears on its last
    version; earlier versions carry the status implied by the milestones known that day
  - a row whose dates cannot be parsed is released on the first day, so validation
    rejects it into quarantine instead of the replay silently dropping it

Replaying every day from the first to the last business date reproduces the source
row counts exactly (see tests/test_replay.py).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

SOURCE_FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}
TABLES = tuple(SOURCE_FILES)

SOURCE_COLUMNS = {
    "orders": ["order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
               "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"],
    "order_items": ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price",
                    "freight_value"],
    "order_payments": ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"],
    "order_reviews": ["review_id", "order_id", "review_score", "review_comment_title", "review_comment_message",
                      "review_creation_date", "review_answer_timestamp"],
    "customers": ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
    "sellers": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "products": ["product_id", "product_category_name", "product_name_lenght", "product_description_lenght",
                 "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm",
                 "product_width_cm"],
    "geolocation": ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng", "geolocation_city",
                    "geolocation_state"],
    "category_translation": ["product_category_name", "product_category_name_english"],
}

# Milestones in the order they normally happen, with the status they imply once known
MILESTONES = [
    ("order_approved_at", "approved"),
    ("order_delivered_carrier_date", "shipped"),
    ("order_delivered_customer_date", "delivered"),
]
TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"
BUSINESS_DATE = "business_date"


def default_data_dir() -> Path:
    return Path(os.getenv("PIPELINE_DATA_DIR", Path(__file__).resolve().parents[2] / "data"))


def source_dir(data_dir: Path | None = None) -> Path:
    return Path(os.getenv("OLIST_SOURCE_DIR", (data_dir or default_data_dir()) / "source"))


def landing_dir(data_dir: Path | None = None) -> Path:
    return Path(os.getenv("OLIST_LANDING_DIR", (data_dir or default_data_dir()) / "landing"))


def day_dir(landing: Path, business_date: date) -> Path:
    return landing / f"dt={business_date.isoformat()}"


# ---------- reading the source ----------

def load_sources(directory: Path) -> dict[str, pd.DataFrame]:
    """Read the 9 CSVs as text, exactly as published (no type guessing, empty stays empty)."""
    frames = {}
    for table, file_name in SOURCE_FILES.items():
        path = Path(directory) / file_name
        if not path.exists():
            raise FileNotFoundError(f"{path} is missing. Run scripts/download_data.py first.")
        frame = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")
        missing = set(SOURCE_COLUMNS[table]) - set(frame.columns)
        if missing:
            raise ValueError(f"{file_name} is missing columns {sorted(missing)}")
        frames[table] = frame[SOURCE_COLUMNS[table]]
    return frames


def _day(values: pd.Series) -> pd.Series:
    """Text timestamps -> midnight of their day (NaT when empty or unparseable)."""
    return pd.to_datetime(values, format=TIMESTAMP_FORMAT, errors="coerce").dt.normalize()


# ---------- building the event stream ----------

def build_events(sources: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Assign every source row (or order version) the business date it becomes known."""
    orders = sources["orders"]
    purchase_day = _day(orders["order_purchase_timestamp"])
    first_day = purchase_day.min()
    purchase_by_order = pd.Series(purchase_day.values, index=orders["order_id"])

    events = {"orders": _order_versions(orders, purchase_day, first_day)}

    def on_purchase_day(frame: pd.DataFrame) -> pd.DataFrame:
        days = frame["order_id"].map(purchase_by_order).fillna(first_day)
        return frame.assign(**{BUSINESS_DATE: days})

    events["order_items"] = on_purchase_day(sources["order_items"])
    events["order_payments"] = on_purchase_day(sources["order_payments"])

    reviews = sources["order_reviews"]
    answered = _day(reviews["review_answer_timestamp"]).fillna(_day(reviews["review_creation_date"]))
    order_day = reviews["order_id"].map(purchase_by_order)
    reviews_day = pd.concat([answered, order_day], axis=1).max(axis=1).fillna(first_day)
    events["order_reviews"] = reviews.assign(**{BUSINESS_DATE: reviews_day})

    customer_day = pd.Series(purchase_day.values, index=orders["customer_id"])
    customer_day = customer_day[~customer_day.index.duplicated()]
    customers = sources["customers"]
    events["customers"] = customers.assign(
        **{BUSINESS_DATE: customers["customer_id"].map(customer_day).fillna(first_day)})

    items_day = sources["order_items"][["order_id", "product_id", "seller_id"]].assign(
        day=sources["order_items"]["order_id"].map(purchase_by_order))
    for table, key in (("sellers", "seller_id"), ("products", "product_id")):
        first_sale = items_day.groupby(key)["day"].min()
        frame = sources[table]
        events[table] = frame.assign(**{BUSINESS_DATE: frame[key].map(first_sale).fillna(first_day)})

    for table in ("geolocation", "category_translation"):
        events[table] = sources[table].assign(**{BUSINESS_DATE: first_day})

    for table, frame in events.items():
        frame[BUSINESS_DATE] = pd.to_datetime(frame[BUSINESS_DATE]).dt.date
        events[table] = frame.sort_values(BUSINESS_DATE, kind="stable").reset_index(drop=True)
    return events


def _order_versions(orders: pd.DataFrame, purchase_day: pd.Series, first_day: pd.Timestamp) -> pd.DataFrame:
    """One row per order per day on which something new became known about it."""
    base = orders.assign(_purchase_day=purchase_day.fillna(first_day))
    known_from = {}
    candidates = [base[["order_id"]].assign(_version_day=base["_purchase_day"])]
    for column, _ in MILESTONES:
        milestone_day = _day(base[column])
        # a milestone stamped before the purchase is known on the purchase date
        known_from[column] = milestone_day.where(milestone_day.isna(), np.maximum(milestone_day, base["_purchase_day"]))
        present = known_from[column].notna()
        candidates.append(base.loc[present, ["order_id"]].assign(_version_day=known_from[column][present]))

    versions = pd.concat(candidates, ignore_index=True).drop_duplicates()
    known = pd.DataFrame({column: day for column, day in known_from.items()}).assign(order_id=base["order_id"])
    versions = versions.merge(base, on="order_id", how="left").merge(
        known.rename(columns={c: f"_known_{c}" for c, _ in MILESTONES}), on="order_id", how="left")

    status = pd.Series("created", index=versions.index)
    for column, implied_status in MILESTONES:
        is_known = versions[f"_known_{column}"].notna() & (versions[f"_known_{column}"] <= versions["_version_day"])
        versions[column] = versions[column].where(is_known, "")
        status = status.mask(is_known, implied_status)

    is_last = versions["_version_day"] == versions.groupby("order_id")["_version_day"].transform("max")
    versions["order_status"] = status.where(~is_last, versions["order_status"])
    versions[BUSINESS_DATE] = versions["_version_day"]
    return versions[SOURCE_COLUMNS["orders"] + [BUSINESS_DATE]]


# ---------- cache, so a daily run doesn't rebuild 1.5M rows of events every time ----------

def _source_fingerprint(directory: Path) -> dict:
    fingerprint = {}
    for file_name in SOURCE_FILES.values():
        stat = (Path(directory) / file_name).stat()
        fingerprint[file_name] = [stat.st_size, int(stat.st_mtime)]
    return fingerprint


def load_events(data_dir: Path | None = None, use_cache: bool = True) -> dict[str, pd.DataFrame]:
    """Events from the parquet cache when the source files haven't changed, else rebuilt."""
    data_dir = Path(data_dir or default_data_dir())
    src = source_dir(data_dir)
    cache = data_dir / "replay_cache"
    meta_path = cache / "_meta.json"
    fingerprint = _source_fingerprint(src)

    if use_cache and meta_path.exists() and json.loads(meta_path.read_text()) == fingerprint:
        return {table: pd.read_parquet(cache / f"{table}.parquet") for table in TABLES}

    logger.info("Building the replay event stream from %s", src)
    events = build_events(load_sources(src))
    if use_cache:
        cache.mkdir(parents=True, exist_ok=True)
        for table, frame in events.items():
            frame.to_parquet(cache / f"{table}.parquet", index=False)
        meta_path.write_text(json.dumps(fingerprint))
    return events


def replay_bounds(events: dict[str, pd.DataFrame]) -> tuple[date, date]:
    """First and last business date in the stream."""
    firsts = [frame[BUSINESS_DATE].min() for frame in events.values() if len(frame)]
    lasts = [frame[BUSINESS_DATE].max() for frame in events.values() if len(frame)]
    return min(firsts), max(lasts)


# ---------- writing landing files ----------

def write_partitions(events: dict[str, pd.DataFrame], landing: Path, start: date, end: date) -> dict[str, dict]:
    """Write dt=<day>/<table>.csv for every day in [start, end], plus a manifest per day.

    A day with no rows for a table gets no file for it, but every day gets a manifest, so the
    ingestion can tell "replayed, nothing happened" apart from "not replayed yet".
    """
    landing = Path(landing)
    manifests = {}
    day = start
    while day <= end:
        manifests[day.isoformat()] = {"business_date": day.isoformat(), "tables": {table: 0 for table in TABLES}}
        day += timedelta(days=1)

    for table, frame in events.items():
        window = frame[(frame[BUSINESS_DATE] >= start) & (frame[BUSINESS_DATE] <= end)]
        for business_date, rows in window.groupby(BUSINESS_DATE, sort=True):
            folder = day_dir(landing, business_date)
            folder.mkdir(parents=True, exist_ok=True)
            rows[SOURCE_COLUMNS[table]].to_csv(folder / f"{table}.csv", index=False, lineterminator="\n")
            manifests[business_date.isoformat()]["tables"][table] = len(rows)

    for iso_day, manifest in manifests.items():
        folder = landing / f"dt={iso_day}"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "_manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifests


def replay(start: date | None = None, end: date | None = None, data_dir: Path | None = None) -> dict[str, dict]:
    """Write the landing files for a date range (default: the whole history)."""
    events = load_events(data_dir)
    first, last = replay_bounds(events)
    start, end = start or first, end or last
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    manifests = write_partitions(events, landing_dir(data_dir), start, end)
    rows = sum(sum(m["tables"].values()) for m in manifests.values())
    logger.info("Replayed %s to %s: %d days, %d rows", start, end, len(manifests), rows)
    return manifests


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Write Olist landing files one business day at a time")
    parser.add_argument("--start", type=date.fromisoformat, help="first business date (default: first in data)")
    parser.add_argument("--end", type=date.fromisoformat, help="last business date (default: last in data)")
    parser.add_argument("--bounds", action="store_true", help="only print the first and last business date")
    args = parser.parse_args()
    if args.bounds:
        first, last = replay_bounds(load_events())
        print(f"{first} {last}")
        return
    replay(args.start, args.end)


if __name__ == "__main__":
    main()
