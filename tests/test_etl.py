# AI assistance: OpenAI ChatGPT, 2026-11-28. Tests reviewed against
# the original Member 2 implementation and the revised ETL contract.
"""Unit and integration tests for distributed Instacart ETL (Spark 3.5.x)."""

import csv
import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "modules"))
from etl import (
    RAW_SCHEMAS,
    _check_output_location,
    build_etl_datasets,
    read_raw_tables,
    run_etl,
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("CP422-ETL-Tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def raw(tmp_path):
    # Two training users, distinct future purchase orders, and an unlabeled
    # Instacart test order (which MUST NOT enter the model/evaluation data).
    rows = {
        "orders": [
            (10, 1, "prior", 1, 0, 8, None),
            (11, 1, "prior", 2, 1, 9, 7),
            (12, 1, "train", 3, 2, 10, 7),
            (20, 2, "prior", 1, 3, 12, None),
            (21, 2, "train", 2, 4, 13, 2),
            (31, 3, "test", 1, 5, 14, None),
        ],
        "order_products__prior": [
            (10, 1, 1, 0), (10, 2, 2, 0),
            (10, 1, 1, 0),  # exact duplicate
            (10, 1, 3, 0),  # duplicate pair with different cart position
            (11, 2, 1, 1), (11, 3, 2, 0),
            (20, 3, 1, 0),
            (None, 1, 1, 0), (10, 0, 4, 0),  # invalid rows
        ],
        "order_products__train": [
            (12, 2, 1, 1), (12, 3, 2, 1),
            (21, 1, 1, 0),
        ],
        "products": [
            (1, "Bread, whole wheat", 1, 1),
            (2, 'Milk "fresh"', 2, 2),
            (3, "Eggs", 2, 2),
        ],
        "aisles": [(1, "Bakery"), (2, "Dairy")],
        "departments": [(1, "Bread"), (2, "Refrigerated")],
    }
    for name, values in rows.items():
        with (tmp_path / (name + ".csv")).open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow([column.strip().split()[0] for column in RAW_SCHEMAS[name].split(",")])
            writer.writerows(values)
    return tmp_path


def test_read_and_build_includes_future_labels(spark, raw):
    # Use fraction 0.5; small samples may hash entirely into one label,
    # but no user/order may enter BOTH partitions.
    result = build_etl_datasets(read_raw_tables(spark, raw.as_uri()), validation_fraction=0.5)
    baskets = {
        row.order_id: (row.items, row.split)
        for row in result["baskets"].collect()
    }
    assert baskets[10] == ([1, 2], "train")
    assert baskets[11] == ([2, 3], "train")
    assert baskets[20] == ([3], "train")
    assert baskets[12][0] == [2, 3]
    assert baskets[21][0] == [1]
    assert baskets[12][1] in ("validation", "evaluation")
    assert baskets[21][1] in ("validation", "evaluation")
    assert 31 not in baskets
    assert result["transactions"].count() == 8
    assert result["metrics"]["order_products__prior"]["invalid_rows"] == 2
    assert result["metrics"]["order_products__prior"]["exact_duplicates_removed"] == 1
    assert result["metrics"]["prior_duplicate_pairs_removed"] == 1
    assert result["products"].filter(F.col("product_name") == 'Milk "fresh"').count() == 1


def test_future_labels_do_not_leak_to_training(spark, raw):
    result = build_etl_datasets(read_raw_tables(spark, raw.as_uri()))
    actual = {row.order_id for row in result["baskets"].filter("split = 'train'").select("order_id").collect()}
    assert actual == {10, 11, 20}
    future = {
        row.order_id for row in result["baskets"].filter("split != 'train'").select("order_id").collect()
    }
    assert future == {12, 21}


def test_split_is_deterministic(spark, raw):
    a = build_etl_datasets(read_raw_tables(spark, raw.as_uri()), 0.5)
    b = build_etl_datasets(read_raw_tables(spark, raw.as_uri()), 0.5)
    mapping = lambda result: {r.order_id: r.split for r in result["baskets"].collect()}
    assert mapping(a) == mapping(b)


def test_invalid_validation_fraction(spark, raw):
    with pytest.raises(ValueError, match="validation_fraction"):
        build_etl_datasets(read_raw_tables(spark, raw.as_uri()), 0)


def test_conflicting_dimension_keys(spark, raw):
    tables = read_raw_tables(spark, raw.as_uri())
    tables["products"] = tables["products"].unionByName(
        tables["products"].filter("product_id = 1").withColumn("product_name", F.lit("Conflict"))
    )
    with pytest.raises(ValueError, match="conflicting duplicate keys"):
        build_etl_datasets(tables)


@pytest.mark.parametrize("table", ["order_products__prior", "order_products__train"])
def test_orphan_product(spark, raw, table):
    tables = read_raw_tables(spark, raw.as_uri())
    tables[table] = tables[table].unionByName(
        tables[table].limit(1).withColumn("product_id", F.lit(999))
    )
    with pytest.raises(ValueError, match="unmatched_.*products"):
        build_etl_datasets(tables)


def test_malformed_numeric_csv_fails(spark, raw):
    with (raw / "orders.csv").open("a", encoding="utf-8") as handle:
        handle.write("not_an_id,1,prior,4,1,12,7\n")
    with pytest.raises(Exception):
        build_etl_datasets(read_raw_tables(spark, raw.as_uri()))


@pytest.mark.parametrize("bad", ["/cp422", "/cp422/raw", "/cp422/processed", "/"])
def test_unsafe_destination_rejected(bad):
    with pytest.raises(ValueError, match="unsafe|overlap"):
        _check_output_location("hdfs://spark-master:9000/cp422/raw", "hdfs://spark-master:9000" + bad)


def test_nested_raw_output_rejected():
    with pytest.raises(ValueError, match="overlap"):
        _check_output_location("file:///tmp/raw", "file:///tmp/raw/processed")


def test_run_replaces_existing_outputs(spark, raw, tmp_path):
    # A larger test dataset guarantees both validation and evaluation splits.
    # Pick real user IDs according to Spark's stable xxhash64.
    sample = spark.range(1, 100).withColumn("bin", F.pmod(F.xxhash64("id"), F.lit(10000)))
    low = sample.filter("bin < 5000").select("id").first().id
    high = sample.filter("bin >= 5000").select("id").first().id
    # Rewrite user IDs to ensure both future partitions exist.
    orders = raw / "orders.csv"
    rows = list(csv.reader(orders.open(newline="", encoding="utf-8")))
    for row in rows[1:]:
        if row[1] == "1":
            row[1] = str(low)
        elif row[1] == "2":
            row[1] = str(high)
    with orders.open("w", newline="", encoding="utf-8") as handle:
        csv.writer(handle).writerows(rows)

    # Keep generated Parquet outside the raw CSV directory.
    output_uri = (tmp_path.parent / (tmp_path.name + "_processed") / "etl").as_uri()
    first = run_etl(spark, raw.as_uri(), output_uri, validation_fraction=0.5)
    second = run_etl(spark, raw.as_uri(), output_uri, validation_fraction=0.5)
    assert first["metrics"]["basket_count"] == 5
    assert second["metrics"]["basket_count"] == 5
    assert second["baskets"].count() == 5
    assert spark.read.text(second["paths"]["metrics"]).count() == 1
