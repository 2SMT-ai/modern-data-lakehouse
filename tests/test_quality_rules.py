"""Tests unitaires des regles qualite : une anomalie injectee = la bonne regle se declenche."""
from datetime import datetime, timedelta

from pyspark.sql.types import (BooleanType, LongType, StringType, StructField,
                               StructType, TimestampType)

from quality_rules import add_quality_flags

SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("order_id", StringType()),
    StructField("customer_id", StringType()), StructField("product_id", StringType()),
    StructField("quantity", LongType()), StructField("unit_price", LongType()),
    StructField("amount", LongType()), StructField("currency", StringType()),
    StructField("payment_method", StringType()), StructField("city", StringType()),
    StructField("event_time", TimestampType()), StructField("event_time_raw", StringType()),
    StructField("parse_ok", BooleanType()),
])


def good_row(**overrides):
    now = datetime.now()
    row = dict(event_id="e1", order_id="ORD-1", customer_id="C00001", product_id="P001",
               quantity=2, unit_price=2500, amount=5000, currency="XOF",
               payment_method="wave", city="Dakar", event_time=now - timedelta(minutes=1),
               event_time_raw="2026-12-18T10:00:00+00:00", parse_ok=True)
    row.update(overrides)
    return row


def failed_rules(spark, **overrides):
    df = spark.createDataFrame([tuple(good_row(**overrides)[f.name] for f in SCHEMA)], SCHEMA)
    return add_quality_flags(df).collect()[0]["failed_rules"]


def test_valid_row_passes_all_rules(spark):
    assert failed_rules(spark) == []


def test_qr01_missing_customer(spark):                      # anomalie A2
    assert failed_rules(spark, customer_id=None) == ["QR-01"]


def test_qr03_negative_amount(spark):                       # anomalie A1
    # montant negatif : QR-03 (validite) ET QR-06 (incoherent avec quantite x prix)
    assert set(failed_rules(spark, amount=-5000)) == {"QR-03", "QR-06"}


def test_qr03_quantity_out_of_range(spark):
    assert "QR-03" in failed_rules(spark, quantity=101, amount=101 * 2500)


def test_qr04_unknown_currency(spark):                      # anomalie A4
    assert failed_rules(spark, currency="???") == ["QR-04"]


def test_qr06_amount_inconsistent(spark):
    assert failed_rules(spark, amount=4999) == ["QR-06"]


def test_qr07_future_date(spark):                           # anomalie A5
    assert failed_rules(spark, event_time=datetime.now() + timedelta(days=30)) == ["QR-07"]


def test_qr07_small_clock_skew_tolerated(spark):
    assert failed_rules(spark, event_time=datetime.now() + timedelta(minutes=2)) == []


def test_qr08_unknown_payment_method(spark):
    assert failed_rules(spark, payment_method="bitcoin") == ["QR-08"]


def test_qr02_unparseable_json(spark):
    row = dict(event_id=None, order_id=None, customer_id=None, product_id=None, quantity=None,
               unit_price=None, amount=None, currency=None, payment_method=None, city=None,
               event_time=None, event_time_raw=None, parse_ok=False)
    df = spark.createDataFrame([tuple(row[f.name] for f in SCHEMA)], SCHEMA)
    rules = add_quality_flags(df).collect()[0]["failed_rules"]
    assert {"QR-01", "QR-02"} <= set(rules)


def test_qr02_bad_date_format(spark):
    rules = failed_rules(spark, event_time=None, event_time_raw="pas-une-date")
    assert "QR-02" in rules


def test_is_valid_flag(spark):
    rows = [tuple(good_row()[f.name] for f in SCHEMA),
            tuple(good_row(currency="???")[f.name] for f in SCHEMA)]
    out = add_quality_flags(spark.createDataFrame(rows, SCHEMA)).select("is_valid").collect()
    assert [r["is_valid"] for r in out] == [True, False]
