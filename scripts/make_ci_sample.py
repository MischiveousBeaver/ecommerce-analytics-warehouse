"""Build the small, real-data sample in tests/fixtures/olist_sample/ used by pytest and CI.

    python scripts/make_ci_sample.py

Deterministic, so rerunning it gives the same files:
  - customers whose md5(customer_unique_id) starts with 00 or 01 (about 1.5% of all customers)
  - plus every customer who used more than one address (exercises the SCD Type 2 dimension)
  - all of their orders across the whole history, with items, payments and reviews
  - the sellers and products those orders reference
  - up to 6 geolocation rows per zip prefix used (duplicates included, so "skipped" is exercised)
    plus every point outside Brazil (exercises the quarantine)
The data is Olist's, licence CC BY-NC-SA 4.0 (see tests/fixtures/olist_sample/LICENSE.md).
"""
import hashlib
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.simulator.replay import SOURCE_FILES, load_sources  # noqa: E402

TARGET = ROOT / "tests" / "fixtures" / "olist_sample"


def main() -> None:
    src = load_sources(ROOT / "data" / "source")
    customers = src["customers"]

    address_columns = ["customer_zip_code_prefix", "customer_city", "customer_state"]
    addresses = customers.drop_duplicates(["customer_unique_id", *address_columns])
    movers = set(addresses["customer_unique_id"][addresses["customer_unique_id"].duplicated()])
    hashed = customers["customer_unique_id"].map(lambda u: hashlib.md5(u.encode()).hexdigest()[:2])
    chosen = set(customers.loc[hashed.isin({"00", "01"}), "customer_unique_id"]) | movers

    sample = {"customers": customers[customers["customer_unique_id"].isin(chosen)]}
    sample["orders"] = src["orders"][src["orders"]["customer_id"].isin(sample["customers"]["customer_id"])]
    order_ids = set(sample["orders"]["order_id"])
    for table in ("order_items", "order_payments", "order_reviews"):
        sample[table] = src[table][src[table]["order_id"].isin(order_ids)]
    sample["sellers"] = src["sellers"][src["sellers"]["seller_id"].isin(sample["order_items"]["seller_id"])]
    sample["products"] = src["products"][src["products"]["product_id"].isin(sample["order_items"]["product_id"])]

    geo = src["geolocation"]
    zips = set(sample["customers"]["customer_zip_code_prefix"]) | set(sample["sellers"]["seller_zip_code_prefix"])
    lat = pd.to_numeric(geo["geolocation_lat"], errors="coerce")
    lng = pd.to_numeric(geo["geolocation_lng"], errors="coerce")
    outside = ~(lat.between(-34.0, 5.5) & lng.between(-74.5, -34.5))
    used = geo[geo["geolocation_zip_code_prefix"].isin(zips)].groupby("geolocation_zip_code_prefix").head(6)
    combined = pd.concat([used, geo[outside]])
    sample["geolocation"] = combined[~combined.index.duplicated()].sort_index()
    sample["category_translation"] = src["category_translation"]

    TARGET.mkdir(parents=True, exist_ok=True)
    for table, file_name in SOURCE_FILES.items():
        sample[table].to_csv(TARGET / file_name, index=False, lineterminator="\n")
        print(f"{file_name:42s} {len(sample[table]):>7} rows")


if __name__ == "__main__":
    main()
