"""Validation must type good rows and reject bad ones with every reason that applies."""
import pandas as pd
import pytest

from src.batch_pipeline.batch_components import geo_hash, validate
from src.simulator.replay import SOURCE_COLUMNS

ID_A, ID_B, ID_C, ID_D = "a" * 32, "b" * 32, "c" * 32, "d" * 32

GOOD = {
    "orders": {"order_id": ID_A, "customer_id": ID_B, "order_status": "delivered",
               "order_purchase_timestamp": "2017-10-02 10:56:33", "order_approved_at": "2017-10-02 11:07:15",
               "order_delivered_carrier_date": "2017-10-04 19:55:00",
               "order_delivered_customer_date": "2017-10-10 21:25:13",
               "order_estimated_delivery_date": "2017-10-18 00:00:00"},
    "order_items": {"order_id": ID_A, "order_item_id": "1", "product_id": ID_C, "seller_id": ID_D,
                    "shipping_limit_date": "2017-10-06 11:07:15", "price": "29.99", "freight_value": "8.72"},
    "order_payments": {"order_id": ID_A, "payment_sequential": "1", "payment_type": "credit_card",
                       "payment_installments": "3", "payment_value": "38.71"},
    "order_reviews": {"review_id": ID_C, "order_id": ID_A, "review_score": "4", "review_comment_title": "",
                      "review_comment_message": "Não testei o produto ainda,\nmas chegou certo.",
                      "review_creation_date": "2017-10-11 00:00:00",
                      "review_answer_timestamp": "2017-10-12 03:43:48"},
    "customers": {"customer_id": ID_B, "customer_unique_id": ID_C, "customer_zip_code_prefix": "03149",
                  "customer_city": "sao paulo", "customer_state": "SP"},
    "sellers": {"seller_id": ID_D, "seller_zip_code_prefix": "13023", "seller_city": "campinas", "seller_state": "SP"},
    "products": {"product_id": ID_C, "product_category_name": "perfumaria", "product_name_lenght": "40",
                 "product_description_lenght": "287", "product_photos_qty": "1", "product_weight_g": "225",
                 "product_length_cm": "16", "product_height_cm": "10", "product_width_cm": "14"},
    "geolocation": {"geolocation_zip_code_prefix": "01037", "geolocation_lat": "-23.5456",
                    "geolocation_lng": "-46.6393", "geolocation_city": "sao paulo", "geolocation_state": "SP"},
    "category_translation": {"product_category_name": "perfumaria", "product_category_name_english": "perfumery"},
}


def frame(table, *changes):
    rows = [{**GOOD[table], **change} for change in (changes or ({},))]
    return pd.DataFrame(rows, columns=SOURCE_COLUMNS[table], dtype=str)


@pytest.mark.parametrize("table", list(GOOD))
def test_good_rows_pass(table):
    result = validate(table, frame(table))
    assert result.rejected.empty, result.rejected["_reason"].tolist()
    assert len(result.valid) == 1


def test_good_order_is_typed():
    valid = validate("orders", frame("orders")).valid.iloc[0]
    assert valid["order_purchase_timestamp"] == pd.Timestamp("2017-10-02 10:56:33")
    assert str(valid["order_estimated_delivery_date"]) == "2017-10-18"


def test_optional_order_milestones_may_be_empty():
    result = validate("orders", frame("orders", {"order_approved_at": "", "order_delivered_carrier_date": "",
                                                 "order_delivered_customer_date": "", "order_status": "created"}))
    assert result.rejected.empty
    assert pd.isna(result.valid.iloc[0]["order_approved_at"])


@pytest.mark.parametrize("table, change, reason", [
    ("orders", {"order_id": "not-an-id"}, "order_id not a 32-character id"),
    ("orders", {"order_status": "lost"}, "order_status not one of"),
    ("orders", {"order_purchase_timestamp": "yesterday"}, "order_purchase_timestamp not a valid date/time"),
    ("orders", {"order_delivered_customer_date": "31/02/2018"}, "order_delivered_customer_date not a valid date/time"),
    ("order_items", {"price": "0"}, "price below 0.01"),
    ("order_items", {"freight_value": "-1.50"}, "freight_value below 0"),
    ("order_items", {"order_item_id": "1.5"}, "order_item_id not a valid number"),
    ("order_payments", {"payment_type": "pix"}, "payment_type not one of"),
    ("order_payments", {"payment_installments": "-1"}, "payment_installments below 0"),
    ("order_reviews", {"review_score": "6"}, "review_score above 5"),
    ("order_reviews", {"review_answer_timestamp": "2017-10-10 00:00:00"}, "review answered before it was created"),
    ("customers", {"customer_zip_code_prefix": "1234"}, "customer_zip_code_prefix not a 5-digit zip prefix"),
    ("customers", {"customer_state": "XX"}, "customer_state not a Brazilian state"),
    ("customers", {"customer_city": ""}, "customer_city is empty"),
    ("products", {"product_weight_g": "heavy"}, "product_weight_g not a valid number"),
    ("geolocation", {"geolocation_lat": "48.8566", "geolocation_lng": "2.3522"}, "coordinates outside Brazil"),
    ("category_translation", {"product_category_name_english": ""}, "product_category_name_english is empty"),
])
def test_bad_rows_are_rejected_with_the_reason(table, change, reason):
    result = validate(table, frame(table, {}, change))
    assert len(result.valid) == 1 and len(result.rejected) == 1
    assert reason in result.rejected["_reason"].iloc[0]


def test_every_reason_is_reported():
    result = validate("order_items", frame("order_items", {"price": "-3", "seller_id": "x"}))
    reason = result.rejected["_reason"].iloc[0]
    assert "price below 0.01" in reason and "seller_id not a 32-character id" in reason


def test_rejected_rows_keep_the_original_text():
    result = validate("order_payments", frame("order_payments", {"payment_value": "12,50"}))
    assert result.rejected["payment_value"].iloc[0] == "12,50"


def test_products_may_miss_their_category_and_measures():
    empty = {column: "" for column in SOURCE_COLUMNS["products"][1:]}
    result = validate("products", frame("products", empty))
    assert result.rejected.empty


def test_geo_hash_is_stable_and_tells_points_apart():
    points = frame("geolocation", {}, {}, {"geolocation_lat": "-23.5457"})
    hashes = geo_hash(points)
    assert hashes.iloc[0] == hashes.iloc[1] != hashes.iloc[2]
    assert hashes.str.len().eq(32).all()
