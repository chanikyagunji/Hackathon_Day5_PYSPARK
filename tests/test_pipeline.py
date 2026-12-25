import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from quickcart import transform  # noqa: E402
from quickcart.common import build_spark  # noqa: E402
from quickcart.incremental import apply_scd2, upsert  # noqa: E402
from quickcart.ingest import raw_schema  # noqa: E402
from quickcart.quality import validate_orders  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = build_spark({"master": "local[2]", "shuffle_partitions": 2}, "tests")
    yield session
    session.stop()


def order(oid="O1", day="2026-01-05", product="P1", qty="2", price="100.00", discount="10"):
    return (oid, day, "C1", product, qty, price, discount, "web", "Pune", None)


def test_rejection_rules_and_duplicates(spark):
    rows = [
        order("ok"), order("slash", day="05/01/2026"),
        order("date", day="31-02-2026"), order("qty", qty="2.5"), order("neg", qty="-1"),
        order("price", price="0"), order("disc", discount="201"),
        order("exact"), order("exact"),
        order("clash", qty="1"), order("clash", qty="3"),
    ]
    clean, rejected, _ = validate_orders(spark.createDataFrame(rows, raw_schema("orders")))
    assert sorted(r.order_id for r in clean.collect()) == ["exact", "ok", "slash"]
    got = sorted((r.order_id, r.rejection_reason) for r in rejected.collect())
    assert got == [("clash", "DUPLICATE_CONFLICT"), ("clash", "DUPLICATE_CONFLICT"),
                   ("date", "INVALID_ORDER_DATE"), ("disc", "INVALID_DISCOUNT"),
                   ("exact", "DUPLICATE_EXACT"), ("neg", "INVALID_QUANTITY"),
                   ("price", "INVALID_UNIT_PRICE;INVALID_DISCOUNT"), ("qty", "INVALID_QUANTITY")]


def test_upsert_is_idempotent_and_old_batch_cannot_undo_a_correction(spark, tmp_path):
    frame = lambda qty: spark.createDataFrame([("O1", "P1", qty)], ["order_id", "product_id", "quantity"])
    path, keys = tmp_path / "silver", ["order_id", "product_id"]
    assert upsert(spark, frame(1), path, keys, "batch_001")["new"] == 1
    assert upsert(spark, frame(1), path, keys, "batch_001")["unchanged"] == 1
    assert upsert(spark, frame(5), path, keys, "batch_002")["changed"] == 1
    assert upsert(spark, frame(1), path, keys, "batch_001")["unchanged"] == 1
    assert [r.quantity for r in spark.read.parquet(str(path)).collect()] == [5]


def test_scd2_versions_and_replay(spark, tmp_path):
    cols = ["customer_id", "customer_name", "email", "city", "customer_segment"]
    frame = lambda city: spark.createDataFrame([("C1", "A", "a@x.com", city, "Consumer")], cols)
    path = tmp_path / "history"
    apply_scd2(spark, frame("Pune"), path, "2026-11-01")
    assert apply_scd2(spark, frame("Delhi"), path, "2026-12-01") == {"inserted": 1, "expired": 1}
    assert apply_scd2(spark, frame("Delhi"), path, "2026-12-01")["inserted"] == 0
    assert apply_scd2(spark, frame("Pune"), path, "2026-11-01")["skipped_out_of_order"]
    rows = sorted(spark.read.parquet(str(path)).collect(), key=lambda r: r.effective_start_date)
    assert [(r.city, str(r.effective_end_date), r.is_current) for r in rows] == [
        ("Pune", "2026-11-30", False), ("Delhi", "9999-12-31", True)]


def test_split_payments_do_not_multiply_orders(spark):
    pay = spark.createDataFrame([("O1", 40.0, "SUCCESS"), ("O1", 60.0, "SUCCESS"), ("O1", 100.0, "FAILED")],
                                ["order_id", "payment_amount", "payment_status"])
    out = transform.payments_per_order(pay).collect()
    assert len(out) == 1 and float(out[0].paid_amount) == 100.0
