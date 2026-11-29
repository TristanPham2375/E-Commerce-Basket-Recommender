"""Unit tests for Member 5 recommendation serving and evaluation (Spark 4.0.1)."""

import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "modules"))
from member5_recommender import evaluate, load_baskets, recommend


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("CP422-Member5-Tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def products(spark):
    return spark.createDataFrame(
        [
            (1, "Bananas", "Fresh Fruits", "Produce"),
            (2, "Milk", "Dairy", "Dairy & Eggs"),
            (3, "Bread", "Bakery", "Bakery"),
            (4, "Eggs", "Dairy", "Dairy & Eggs"),
        ],
        ["product_id", "product_name", "aisle", "department"],
    )


@pytest.fixture()
def rules(spark):
    return spark.createDataFrame(
        [
            (["1"], ["2"], 0.4, 0.8, 2.0),
            (["1"], ["3"], 0.3, 0.6, 1.5),
            (["2"], ["4"], 0.2, 0.5, 1.2),
        ],
        ["antecedent", "consequent", "support", "confidence", "lift"],
    )


@pytest.fixture()
def integer_rules(spark):
    """Mirror MLlib FP-Growth: antecedent and consequent are array<int>."""
    return spark.createDataFrame(
        [
            ([1], [2], 0.4, 0.8, 2.0),
            ([1], [3], 0.3, 0.6, 1.5),
            ([2], [4], 0.2, 0.5, 1.2),
        ],
        ["antecedent", "consequent", "support", "confidence", "lift"],
    )


@pytest.fixture()
def baskets(spark, tmp_path):
    df = spark.createDataFrame(
        [
            (100, 1, 1, [1, 2, 3, 4], "evaluation"),
            (101, 2, 1, [1, 3], "evaluation"),
            (102, 3, 1, [1, 2, 3, 4], "train"),
        ],
        ["order_id", "user_id", "order_number", "items", "split"],
    )
    path = (tmp_path / "baskets").as_uri()
    df.write.mode("overwrite").partitionBy("split").parquet(path)
    return load_baskets(spark, path, "evaluation", min_items=4)


def test_recommend_excludes_cart_items(rules, products):
    recs = recommend(rules, products, [1], top_k=10).collect()
    recommended_ids = {row["product_id"] for row in recs}
    assert recommended_ids == {2, 3}
    assert 1 not in recommended_ids


def test_recommend_ranks_by_score(rules, products):
    recs = recommend(rules, products, [1], top_k=1).collect()
    assert recs[0]["product_id"] == 2


def test_recommend_empty_cart_rejected(rules, products):
    with pytest.raises(ValueError, match="cart_items"):
        recommend(rules, products, [], top_k=5)


def test_recommend_no_matching_rules(rules, products):
    recs = recommend(rules, products, [4], top_k=10).collect()
    assert recs == []


def test_evaluate_filters_short_baskets(baskets):
    rows = baskets.collect()
    assert len(rows) == 1
    assert rows[0]["order_id"] == 100


def test_evaluate_recovers_held_out_items(rules, products, baskets):
    metrics = evaluate(rules, products, baskets, k_values=(1, 5))
    assert metrics["evaluated_baskets"] == 1
    assert metrics[5]["hit_rate"] == 1.0
    assert metrics[5]["recall"] == 1.0
    assert 0.0 <= metrics[5]["coverage"] <= 1.0
    assert metrics[1]["recall"] == 0.5


def test_evaluate_rejects_empty_baskets(rules, products, baskets):
    empty = baskets.filter("order_id < 0")
    with pytest.raises(ValueError, match="no baskets"):
        evaluate(rules, products, empty)

def test_recommend_accepts_integer_mllib_rules(integer_rules, products):
    # Real HDFS FP-Growth rules use integer IDs, unlike the legacy test rules.
    recs = recommend(integer_rules, products, [1], top_k=5).collect()
    assert [row["product_id"] for row in recs] == [2, 3]
    assert all(row["product_id"] != 1 for row in recs)


def test_load_baskets_preserves_integer_ids(baskets):
    # End-to-end evaluation must not silently cast ETL product IDs to strings.
    assert baskets.schema["items"].dataType.elementType.simpleString() == "int"
    assert baskets.first()["items"] == [1, 2, 3, 4]


def test_evaluate_accepts_integer_mllib_rules(integer_rules, products, baskets):
    # Integer rules and baskets must work together without adapter cells.
    metrics = evaluate(integer_rules, products, baskets, k_values=(1, 5))
    assert metrics["evaluated_baskets"] == 1
    assert metrics[5]["hit_rate"] == 1.0
    assert metrics[5]["recall"] == 1.0
    assert metrics[1]["recall"] == 0.5


def test_recommend_uses_same_rule_for_score_and_explanation(spark, products):
    """Do not mix the max confidence of one rule with the lift of another."""
    overlapping_rules = spark.createDataFrame(
        [
            ([1], [3], 0.1, 0.80, 1.00),  # score 0.80
            ([2], [3], 0.1, 0.40, 3.00),  # score 1.20; should win
        ],
        ["antecedent", "consequent", "support", "confidence", "lift"],
    )

    result = recommend(overlapping_rules, products, [1, 2], top_k=5).collect()
    assert len(result) == 1
    winner = result[0]
    assert winner["product_id"] == 3
    assert winner["score"] == pytest.approx(1.20)
    assert winner["confidence"] == pytest.approx(0.40)
    assert winner["lift"] == pytest.approx(3.00)


def test_recommend_breaks_equal_scores_by_product_id(spark, products):
    """Top-K order is stable when two products have identical rule scores."""
    tied_rules = spark.createDataFrame(
        [
            ([1], [3], 0.1, 0.50, 2.00),
            ([1], [2], 0.1, 0.50, 2.00),
        ],
        ["antecedent", "consequent", "support", "confidence", "lift"],
    )

    result = recommend(tied_rules, products, [1], top_k=2).collect()
    assert [row["product_id"] for row in result] == [2, 3]
