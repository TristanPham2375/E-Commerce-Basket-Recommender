# AI assistance: OpenAI ChatGPT, November 29, 2026.
# Regression tests for the team's refactored Spark MLlib FP-Growth module.
"""Test correctness, data-split isolation, scoring and output reproducibility."""

import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "modules"))
from fpgrowth import (
    _validate_output_paths,
    evaluate_fpgrowth,
    evaluation_probes,
    recommend_cart,
    run_fpgrowth,
    train_fpgrowth,
    training_baskets,
    tune_fpgrowth,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("CP422-FPGrowth-Tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def baskets(spark):
    # 6 historical baskets; all future baskets MUST remain unseen during fit.
    # {1,2} support = 4/6; {1}->{2} confidence = 4/5.
    rows = [
        (1, "train", [1, 2]),
        (2, "train", [1, 2]),
        (3, "train", [1, 3]),
        (4, "train", [2, 3]),
        (5, "train", [1, 2, 3]),
        (6, "train", [1, 2]),
        (100, "validation", [1, 2]),
        (101, "validation", [1, 2, 3]),
        (102, "validation", [2, 3]),
        (103, "validation", [99, 100]),
        (200, "evaluation", [1, 2]),
        (201, "evaluation", [99, 100]),
    ]
    return spark.createDataFrame(rows, "order_id long, split string, items array<int>")


@pytest.fixture(scope="module")
def model(baskets):
    return train_fpgrowth(baskets, min_support=0.5, min_confidence=0.7, num_partitions=2)


def test_training_split_excludes_future_orders(baskets):
    items = training_baskets(baskets)
    assert items.count() == 6
    assert not any(99 in row.items for row in items.collect())


def test_frequent_itemsets_and_rule_statistics(model):
    observed = {
        frozenset(row.items): row.freq for row in model.freqItemsets.collect()
    }
    assert observed[frozenset((1, 2))] == 4
    assert frozenset((99, 100)) not in observed
    rules = model.associationRules.collect()
    rule = next(
        row for row in rules
        if row.antecedent == [1] and row.consequent == [2]
    )
    assert rule.confidence == pytest.approx(0.8)
    assert rule.support == pytest.approx(4 / 6)
    assert rule.lift == pytest.approx(0.8 / (5 / 6))


def test_cart_recommendations_exclude_owned_items(model):
    recommendations = recommend_cart(model, cart=[1, 1], top_k=5).collect()
    assert recommendations
    assert recommendations[0].product_id == 2
    assert all(row.product_id != 1 for row in recommendations)
    assert recommendations[0].confidence == pytest.approx(0.8)
    assert recommend_cart(model, cart=[999], top_k=5).count() == 0


def test_invalid_cart_and_training_parameters(baskets, model):
    with pytest.raises(ValueError, match="cart"):
        recommend_cart(model, [])
    with pytest.raises(ValueError, match="top_k"):
        recommend_cart(model, [1], top_k=0)
    with pytest.raises(ValueError, match="min_support"):
        train_fpgrowth(baskets, min_support=0)
    with pytest.raises(ValueError, match="min_confidence"):
        train_fpgrowth(baskets, min_confidence=2)


def test_evaluation_probes_hide_one_unseen_item(baskets):
    probes = evaluation_probes(baskets, "validation").collect()
    assert len(probes) == 4
    assert all(row.heldout not in row.items for row in probes)
    assert all(len(row.items) >= 1 for row in probes)
    assert {row.split for row in probes} == {"validation"}
    again = {
        row.order_id: row.heldout
        for row in evaluation_probes(baskets, "validation").collect()
    }
    assert again == {row.order_id: row.heldout for row in probes}
    with pytest.raises(ValueError, match="Evaluation split"):
        evaluation_probes(baskets, "train")


def test_evaluation_metrics_on_future_only(model, baskets):
    result = evaluate_fpgrowth(model, baskets, "validation")
    assert result["eligible_orders"] == 4
    assert 0 <= result["hit_rate_any"] <= 1
    assert 0 <= result["recommendation_coverage"] <= 1
    assert result["hit_orders"] <= result["covered_orders"]
    evaluation = evaluate_fpgrowth(model, baskets, "evaluation")
    assert evaluation["eligible_orders"] == 2



def test_distributed_evaluation_matches_spark_transform_on_small_fixture(model, baskets):
    """Reference-check optimized evaluation against Spark's original API."""
    probes = evaluation_probes(baskets, "validation")
    predictions = model.transform(probes)
    reference = predictions.agg(
        F.count("*").alias("orders"),
        F.sum((F.size("prediction") > 0).cast("int")).alias("covered"),
        F.sum(F.expr("cast(array_contains(prediction, heldout) as int)")).alias("hits"),
        F.avg(F.size("prediction")).alias("mean_size"),
    ).first()
    result = evaluate_fpgrowth(model, baskets, "validation")
    assert result["eligible_orders"] == reference.orders
    assert result["covered_orders"] == reference.covered
    assert result["hit_orders"] == reference.hits
    assert result["avg_predictions"] == pytest.approx(reference.mean_size)


def test_no_matching_rules_returns_zero_coverage(baskets):
    """Support=1 makes the synthetic training baskets contain no useful pairs."""
    model = train_fpgrowth(
        baskets, min_support=1.0, min_confidence=0.9, num_partitions=2
    )
    summary = evaluate_fpgrowth(model, baskets, "validation")
    assert summary["covered_orders"] == 0
    assert summary["hit_orders"] == 0
    assert summary["hit_rate_any"] == 0.0


def test_confidence_tuning_reuses_support_model(baskets):
    tuned, records, best = tune_fpgrowth(
        baskets, configurations=[(0.5, 0.7), (0.5, 0.95)], num_partitions=2
    )
    assert len(records) == 2
    assert records[0]["min_support"] == records[1]["min_support"] == 0.5
    # The two thresholds must change the rules on the *Java* FP-Growth model.
    # Previously .setMinConfidence() updated only the Python-side param; both
    # rows incorrectly reported the same rule count.
    assert records[0]["rule_count"] == 2
    assert records[1]["rule_count"] == 0
    assert tuned.getMinConfidence() == best["min_confidence"]
    assert tuned._java_obj.getMinConfidence() == pytest.approx(best["min_confidence"])


def test_output_safety_guards():
    with pytest.raises(ValueError, match="Unsafe"):
        _validate_output_paths(
            "hdfs://spark-master:9000/cp422/processed/etl/baskets",
            "hdfs://spark-master:9000/cp422/models",
        )
    with pytest.raises(ValueError, match="overlap"):
        _validate_output_paths("file:///tmp/input/baskets", "file:///tmp/input")


def test_run_writes_and_rewrites_model_artifacts(spark, baskets, tmp_path):
    source = (tmp_path / "baskets").as_uri()
    output = (tmp_path / "models" / "fpgrowth").as_uri()
    baskets.write.mode("overwrite").parquet(source)
    first = run_fpgrowth(
        spark, source, output,
        min_support=0.5, min_confidence=0.7, num_partitions=2,
        run_tuning=False,
    )
    second = run_fpgrowth(
        spark, source, output,
        min_support=0.5, min_confidence=0.7, num_partitions=2,
        run_tuning=False,
    )
    assert first["metrics"]["training_baskets"] == 6
    assert second["metrics"]["training_baskets"] == 6
    assert second["metrics"]["association_rule_count"] >= 1
    assert spark.read.parquet(second["paths"]["association_rules"]).count() >= 1
    metadata = spark.read.text(second["paths"]["metrics"]).first().value
    assert json.loads(metadata)["min_support"] == 0.5
