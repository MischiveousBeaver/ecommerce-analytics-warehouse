"""The replay simulator must turn the static CSVs into a believable daily feed without losing,
inventing or changing a single row."""
from datetime import timedelta

import pandas as pd

from src.simulator.replay import (
    BUSINESS_DATE,
    MILESTONES,
    SOURCE_COLUMNS,
    TABLES,
    replay_bounds,
    write_partitions,
)

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"


def _day(values):
    return pd.to_datetime(values.replace("", None), format=TIMESTAMP_FORMAT).dt.date


def test_full_replay_reproduces_every_source_row(sample_sources, sample_events, replayed):
    _, manifests = replayed

    for table in TABLES:
        landed = sum(manifest["tables"][table] for manifest in manifests.values())
        if table == "orders":
            assert sample_events["orders"]["order_id"].nunique() == len(sample_sources["orders"])
        else:
            assert landed == len(sample_sources[table]), table


def test_every_day_gets_a_manifest(sample_events, replayed):
    folder, manifests = replayed
    first, last = replay_bounds(sample_events)
    assert len(manifests) == (last - first).days + 1
    assert all((folder / f"dt={day}" / "_manifest.json").exists() for day in manifests)


def test_last_version_of_every_order_equals_the_source_row(sample_sources, sample_events):
    versions = sample_events["orders"]
    last = versions.sort_values(BUSINESS_DATE).drop_duplicates("order_id", keep="last").set_index("order_id")
    source = sample_sources["orders"].set_index("order_id")
    columns = SOURCE_COLUMNS["orders"][1:]
    pd.testing.assert_frame_equal(last.loc[source.index, columns], source[columns], check_dtype=False)


def test_no_version_appears_before_its_purchase(sample_events):
    versions = sample_events["orders"]
    assert (versions[BUSINESS_DATE] >= _day(versions["order_purchase_timestamp"])).all()


def test_a_version_only_shows_milestones_already_reached(sample_events):
    versions = sample_events["orders"]
    purchase = _day(versions["order_purchase_timestamp"])
    for column, _ in MILESTONES:
        known = versions[column] != ""
        reached = _day(versions.loc[known, column]).combine(purchase[known], max)
        assert (reached <= versions.loc[known, BUSINESS_DATE]).all(), column


def test_a_delivered_order_starts_undelivered(sample_events, sample_sources):
    source = sample_sources["orders"]
    delivered = _day(source["order_delivered_customer_date"])
    purchased = _day(source["order_purchase_timestamp"])
    delivered_later = source[(source["order_status"] == "delivered") & (delivered > purchased)]
    order_id = delivered_later["order_id"].iloc[0]
    versions = sample_events["orders"][sample_events["orders"]["order_id"] == order_id].sort_values(BUSINESS_DATE)
    assert len(versions) >= 2
    assert versions["order_delivered_customer_date"].iloc[0] == ""
    assert versions["order_status"].iloc[0] != "delivered"
    assert versions["order_status"].iloc[-1] == "delivered"


def test_reviews_arrive_when_answered(sample_events):
    reviews = sample_events["order_reviews"]
    answered = _day(reviews["review_answer_timestamp"])
    assert (reviews[BUSINESS_DATE] >= answered).all()
    # only reviews answered before their own order's purchase are moved (to the purchase date)
    assert (reviews[BUSINESS_DATE] == answered).mean() > 0.99


def test_sellers_and_products_arrive_with_their_first_sale(sample_events):
    items = sample_events["order_items"]
    for table, key in (("sellers", "seller_id"), ("products", "product_id")):
        first_sale = items.groupby(key)[BUSINESS_DATE].min()
        arrived = sample_events[table].set_index(key)[BUSINESS_DATE]
        assert (arrived == first_sale.loc[arrived.index]).all(), table


def test_reference_data_arrives_on_the_first_day(sample_events):
    first, _ = replay_bounds(sample_events)
    for table in ("geolocation", "category_translation"):
        assert (sample_events[table][BUSINESS_DATE] == first).all()


def test_landing_files_keep_text_exactly(sample_sources, replayed):
    folder, _ = replayed
    files = sorted(folder.glob("dt=*/order_reviews.csv"))
    landed = pd.concat(pd.read_csv(f, dtype=str, keep_default_na=False) for f in files)
    source = sample_sources["order_reviews"]
    merged = landed.merge(source, on=["review_id", "order_id"], suffixes=("_landed", "_source"))
    assert len(merged) == len(source)
    # multi-line review comments survive the round trip unchanged
    assert (merged["review_comment_message_landed"] == merged["review_comment_message_source"]).all()


def test_replaying_a_single_day_writes_only_that_day(sample_events, tmp_path):
    first, _ = replay_bounds(sample_events)
    day = first + timedelta(days=60)
    manifests = write_partitions(sample_events, tmp_path, day, day)
    assert list(manifests) == [day.isoformat()]
    assert [p.name for p in tmp_path.iterdir()] == [f"dt={day.isoformat()}"]
