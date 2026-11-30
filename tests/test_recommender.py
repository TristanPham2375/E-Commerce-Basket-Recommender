"""Recommendation ranking and evaluation tests, verified with Spark 3.5.8."""

import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "modules"))
from recommender import evaluate, load_baskets, recommend, qualitative_samples
from fpgrowth import evaluation_probes


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("CP422-Recommender-Tests")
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


def test_evaluate_uses_same_single_holdout_as_module3(rules, products, baskets):
    probe = evaluation_probes(baskets, split="evaluation").first()
    assert len(probe["items"]) == 3  # One of four products is hidden.

    metrics = evaluate(rules, products, baskets, k_values=(1, 5))
    assert metrics["evaluated_baskets"] == 1
    recommended = recommend(rules, products, probe["items"], top_k=5).collect()
    top5_ids = {row["product_id"] for row in recommended}
    expected_hit = float(probe["heldout"] in top5_ids)

    # For one target, recall@K equals hit-rate@K.
    assert metrics[5]["hit_rate"] == expected_hit
    assert metrics[5]["recall"] == expected_hit
    assert metrics[1]["hit_rate"] <= metrics[5]["hit_rate"]
    assert metrics[1]["recall"] == metrics[1]["hit_rate"]
    assert 0.0 <= metrics[5]["catalog_coverage"] <= 1.0
    assert 0.0 <= metrics[5]["recommendation_coverage"] <= 1.0


def test_evaluate_rejects_empty_baskets(rules, products, baskets):
    empty = baskets.filter("order_id < 0")
    with pytest.raises(ValueError, match="no eligible baskets"):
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
    probe = evaluation_probes(baskets, split="evaluation").first()
    metrics = evaluate(integer_rules, products, baskets, k_values=(1, 5))
    expected = float(probe["heldout"] in {
        row["product_id"] for row in recommend(
            integer_rules, products, probe["items"], top_k=5
        ).collect()
    })
    assert metrics["evaluated_baskets"] == 1
    assert metrics[5]["hit_rate"] == expected
    assert metrics[5]["recall"] == expected
    assert metrics[1]["hit_rate"] <= metrics[5]["hit_rate"]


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


def test_ranked_k_metrics_and_two_types_of_coverage(spark, products, baskets):
    # Construct a sure miss at rank 1 and a sure hit at rank 2.
    probe = evaluation_probes(baskets, split="evaluation").first()
    anchor = int(probe["items"][0])
    hidden = int(probe["heldout"])
    extra_catalog = spark.createDataFrame(
        [(5, "Decoy", "other", "other")],
        products.schema
    )
    full_catalog = products.unionByName(extra_catalog)
    ranking_rules = spark.createDataFrame(
        [
            ([anchor], [5], 0.01, 0.9, 2.0),       # score 1.80 (false)
            ([anchor], [hidden], 0.01, 0.5, 1.0),  # score 0.50 (correct)
        ],
        ["antecedent", "consequent", "support", "confidence", "lift"]
    )

    metrics = evaluate(ranking_rules, full_catalog, baskets, k_values=(1, 2))
    assert metrics["evaluated_baskets"] == 1
    assert metrics[1]["hit_rate"] == 0.0
    assert metrics[2]["hit_rate"] == 1.0
    assert metrics[2]["recall"] == 1.0
    assert metrics[1]["recommendation_coverage"] == 1.0
    assert metrics[1]["catalog_coverage"] == pytest.approx(1 / 5)
    assert metrics[2]["catalog_coverage"] == pytest.approx(2 / 5)
    assert metrics[2]["coverage"] == metrics[2]["catalog_coverage"]


def test_no_matching_rules_preserves_evaluation_denominator(
    spark, products, baskets
):
    # A cart without recommendations still counts as an eligible basket.
    unmatched_rules = spark.createDataFrame(
        [([99], [2], 0.01, 0.5, 2.0)],
        ["antecedent", "consequent", "support", "confidence", "lift"]
    )
    metrics = evaluate(unmatched_rules, products, baskets, k_values=(1, 5))
    assert metrics["evaluated_baskets"] == 1
    for k in (1, 5):
        assert metrics[k]["hit_rate"] == 0.0
        assert metrics[k]["recall"] == 0.0
        assert metrics[k]["recommendation_coverage"] == 0.0
        assert metrics[k]["catalog_coverage"] == 0.0


def test_qualitative_sample_uses_module3_holdout(rules, products, baskets):
    expected = evaluation_probes(baskets, split="evaluation").first()
    samples = qualitative_samples(
        rules, products, baskets, n=1, top_k=2, split="evaluation"
    )
    assert len(samples) == 1
    assert samples[0]["order_id"] == expected["order_id"]
    assert samples[0]["held_out_item"] == expected["heldout"]
    assert samples[0]["cart_product_ids"] == expected["items"]
    assert expected["heldout"] not in samples[0]["cart_product_ids"]


def test_evaluation_rejects_invalid_k_and_fraction(rules, products, baskets):
    with pytest.raises(ValueError, match="k_values"):
        evaluate(rules, products, baskets, k_values=(0,))
    with pytest.raises(ValueError, match="eval_fraction"):
        evaluate(rules, products, baskets, eval_fraction=0)
