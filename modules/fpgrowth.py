# AI assistance: OpenAI ChatGPT, November 29, 2026.
# Refactored from the team's Gemini-assisted modules/member3_fpgrowth.py.
# Validate results and resource use on the actual Hadoop/YARN cluster.
"""Distributed Spark MLlib FP-Growth: mining, cart recommendations and evaluation.

Only historical prior baskets (split='train') are used for fitting.
Validation/final evaluation use labeled future orders with one item hidden.
The held-out item is never included in the model input or the visible cart.
"""

import json
import time
from urllib.parse import urlsplit

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, IntegralType

TRAIN = "train"
VALIDATION = "validation"
EVALUATION = "evaluation"

DEFAULT_CONFIGS = (
    (0.010, 0.30),
    (0.010, 0.40),
    (0.005, 0.30),
    (0.020, 0.30),
)


def _check_baskets(baskets):
    required = {"order_id", "split", "items"}
    missing = required.difference(baskets.columns)
    if missing:
        raise ValueError("Baskets are missing columns: " + ", ".join(sorted(missing)))
    item_type = baskets.schema["items"].dataType
    if not isinstance(item_type, ArrayType) or not isinstance(item_type.elementType, IntegralType):
        raise TypeError("items must be an array of integer product IDs from the ETL")


def _clean_items(baskets):
    """Deduplicate items and drop nulls without converting product IDs to strings."""
    return (
        baskets.withColumn(
            "items",
            F.expr("array_sort(array_distinct(filter(items, x -> x IS NOT NULL)))"),
        )
        .filter(F.size("items") > 0)
    )


def training_baskets(baskets):
    """Return the only baskets that are allowed into FP-Growth fitting."""
    _check_baskets(baskets)
    return (
        _clean_items(baskets.filter(F.col("split") == TRAIN))
        .select("items")
    )


def train_fpgrowth(
    baskets, min_support=0.01, min_confidence=0.30, num_partitions=4
):
    """Fit FP-Growth on historical orders only; return Spark FPGrowthModel."""
    if not (0 < min_support <= 1):
        raise ValueError("min_support must be between 0 (exclusive) and 1")
    if not (0 <= min_confidence <= 1):
        raise ValueError("min_confidence must be between 0 and 1")
    if int(num_partitions) != num_partitions or num_partitions < 1:
        raise ValueError("num_partitions must be a positive integer")
    train = training_baskets(baskets)
    if not train.limit(1).count():
        raise ValueError("No nonempty historical training baskets found")

    estimator = FPGrowth(
        itemsCol="items",
        predictionCol="prediction",
        minSupport=float(min_support),
        minConfidence=float(min_confidence),
        numPartitions=int(num_partitions),
    )
    return estimator.fit(train)


def recommend_cart(model, cart, top_k=10):
    """Return ranked, distinct product recommendations from applicable rules.

    Each recommended product is scored using its strongest matching rule;
    matching means every antecedent item is in the current cart. This function
    works with integer product IDs and never returns a product already in cart.
    It does not retrain the model.
    """
    if not isinstance(top_k, int) or top_k <= 0:
        raise ValueError("top_k must be a positive integer")
    if not cart:
        raise ValueError("cart must contain at least one product")
    cart = sorted({int(x) for x in cart})
    if any(product_id <= 0 for product_id in cart):
        raise ValueError("cart must contain positive product IDs")

    cart_literal = F.array(*[F.lit(product_id) for product_id in cart])
    matches = (
        model.associationRules
        .filter(F.size(F.array_except(F.col("antecedent"), cart_literal)) == 0)
        .withColumn("product_id", F.explode("consequent"))
        .filter(~F.array_contains(cart_literal, F.col("product_id")))
    )
    return (
        matches.groupBy("product_id")
        .agg(F.max(F.struct("confidence", "lift", "support")).alias("best_rule"))
        .select("product_id", "best_rule.*")
        .orderBy(
            F.desc("confidence"), F.desc("lift"),
            F.desc("support"), F.asc("product_id")
        )
        .limit(top_k)
    )


def evaluation_probes(baskets, split=VALIDATION):
    """Expose a partial future basket and hide one deterministic product.

    This simulates a partially completed shopping cart. Only baskets with at
    least two items qualify. The hidden product is selected by a stable hash of
    order_id, NOT by sorted product position or random state.
    """
    if split not in (VALIDATION, EVALUATION):
        raise ValueError("Evaluation split must be validation or evaluation")
    _check_baskets(baskets)
    future = _clean_items(baskets.filter(F.col("split") == split))
    return (
        future.filter(F.size("items") >= 2)
        .withColumn(
            "_heldout_position",
            (F.pmod(F.xxhash64("order_id"), F.size("items")) + F.lit(1)).cast("int"),
        )
        .withColumn("heldout", F.element_at(F.col("items"), F.col("_heldout_position")))
        .withColumn("items", F.expr("filter(items, x -> x <> heldout)"))
        .drop("_heldout_position")
    )


def evaluate_fpgrowth(model, baskets, split=VALIDATION):
    """Distributed hold-one-item-out evaluation without model.transform().

    Spark FP-Growth transform collects all association rules at the driver and
    broadcasts them. For larger rule sets this can exhaust driver/executor
    resources. Instead, index rules by one antecedent item, join them to cart
    items on that key, and verify the complete antecedent is contained in the
    visible cart. No association-rule collection or cart/rule cross-join.

    Computes *unranked* hit-rate@any and recommendation coverage. Ranked
    HitRate@K/Recall@K belongs to the recommendation evaluation module.
    """
    probes = evaluation_probes(baskets, split).select(
        "order_id", "items", "heldout"
    )
    # Every nonempty rule antecedent has a first item. A matching cart must
    # contain that item, so the equijoin cannot omit any applicable rules.
    rules = (
        model.associationRules
        .filter(F.size("antecedent") > 0)
        .select(
            F.element_at("antecedent", 1).alias("_anchor"),
            "antecedent",
            "consequent",
        )
    )
    cart_items = probes.select(
        "order_id", "heldout", "items",
        F.explode("items").alias("_anchor"),
    )
    candidates = (
        cart_items.join(rules, "_anchor", "inner")
        .filter(
            F.size(F.array_except(F.col("antecedent"), F.col("items"))) == 0
        )
        .select(
            "order_id", "heldout",
            F.explode(
                F.array_except(F.col("consequent"), F.col("items"))
            ).alias("product_id"),
        )
        .dropDuplicates(["order_id", "product_id"])
    )
    per_order = (
        candidates.groupBy("order_id")
        .agg(
            F.count("*").alias("prediction_count"),
            F.max(
                (F.col("product_id") == F.col("heldout")).cast("int")
            ).alias("hit"),
        )
    )
    # Left join retains future baskets for which NO association rule matches.
    summary = (
        probes.select("order_id")
        .join(per_order, "order_id", "left")
        .fillna({"prediction_count": 0, "hit": 0})
        .agg(
            F.count("*").alias("orders"),
            F.sum((F.col("prediction_count") > 0).cast("int")).alias("covered"),
            F.sum("hit").alias("hits"),
            F.avg("prediction_count").alias("avg_predictions"),
        )
        .first()
    )

    count = int(summary["orders"])
    if count == 0:
        raise ValueError("No eligible future baskets with >=2 items in " + split)
    covered = int(summary["covered"] or 0)
    hits = int(summary["hits"] or 0)
    return {
        "split": split,
        "eligible_orders": count,
        "covered_orders": covered,
        "hit_orders": hits,
        "recommendation_coverage": covered / count,
        "hit_rate_any": hits / count,
        "hit_rate_given_coverage": hits / covered if covered else 0.0,
        "avg_predictions": float(summary["avg_predictions"] or 0),
    }


def tune_fpgrowth(baskets, configurations=DEFAULT_CONFIGS, num_partitions=4):
    """Evaluate support/confidence choices on VALIDATION only, never evaluation.

    A fitted FP-Growth model is reused when only confidence changes:
    confidence affects rule filtering, not frequent-itemset mining.
    """
    configurations = list(configurations)
    if not configurations:
        raise ValueError("At least one configuration is required")
    models = {}
    rows = []
    for support, confidence in configurations:
        support, confidence = float(support), float(confidence)
        if support not in models:
            models[support] = train_fpgrowth(
                baskets, support, confidence, num_partitions
            )
        # FPGrowthModel.setMinConfidence updates Python params but does not
        # synchronize the underlying JVM model used by associationRules.
        # copy(extra) applies the new value to both Python and Java.
        base_model = models[support]
        model = base_model.copy({base_model.minConfidence: confidence})
        start = time.perf_counter()
        scores = evaluate_fpgrowth(model, baskets, VALIDATION)
        rows.append({
            "min_support": support,
            "min_confidence": confidence,
            "num_partitions": int(num_partitions),
            "rule_count": model.associationRules.count(),
            "frequent_itemset_count": model.freqItemsets.count(),
            "validation_hit_rate_any": scores["hit_rate_any"],
            "validation_coverage": scores["recommendation_coverage"],
            "validation_eligible_orders": scores["eligible_orders"],
            "validation_seconds": round(time.perf_counter() - start, 2),
        })
    # Higher hit rate first, then coverage, then fewer rules to break ties.
    best = max(
        rows, key=lambda row: (
            row["validation_hit_rate_any"], row["validation_coverage"],
            -row["rule_count"], row["min_support"],
        )
    )
    base_model = models[best["min_support"]]
    selected_model = base_model.copy({
        base_model.minConfidence: best["min_confidence"]
    })
    return selected_model, rows, best


def _validate_output_paths(baskets_path, output_root):
    src = urlsplit(baskets_path.rstrip("/"))
    dst = urlsplit(output_root.rstrip("/"))
    if not dst.path or dst.path in ("/", "/cp422", "/cp422/raw", "/cp422/processed", "/cp422/models"):
        raise ValueError("Unsafe model output root: " + output_root)
    if src.scheme == dst.scheme and src.netloc == dst.netloc:
        source, target = src.path.rstrip("/"), dst.path.rstrip("/")
        if target == source or target.startswith(source + "/") or source.startswith(target + "/"):
            raise ValueError("Model output root must not overlap input baskets")


def run_fpgrowth(
    spark, baskets_path, output_root,
    min_support=0.01, min_confidence=0.30, num_partitions=4,
    run_tuning=False, configurations=DEFAULT_CONFIGS,
):
    """Run the distributed pipeline and persist model, rules and metrics.

    Writes only to the dedicated output_root; original ETL inputs are untouched.
    Parameter tuning (three supports by default) is optional because it is
    expensive on the full 3.2M-basket training split.
    """
    _validate_output_paths(baskets_path, output_root)
    started = time.perf_counter()
    baskets = spark.read.parquet(baskets_path)
    _check_baskets(baskets)

    if run_tuning:
        model, experiments, chosen = tune_fpgrowth(
            baskets, configurations, num_partitions
        )
        min_support, min_confidence = chosen["min_support"], chosen["min_confidence"]
    else:
        model = train_fpgrowth(baskets, min_support, min_confidence, num_partitions)
        experiments = None

    rules = model.associationRules
    itemsets = model.freqItemsets
    validation = evaluate_fpgrowth(model, baskets, VALIDATION)
    base = output_root.rstrip("/")
    paths = {
        "model": base + "/model",
        "frequent_itemsets": base + "/frequent_itemsets",
        "association_rules": base + "/association_rules",
        "metrics": base + "/metrics",
        "tuning": base + "/parameter_tuning",
    }
    itemsets.write.mode("overwrite").parquet(paths["frequent_itemsets"])
    rules.write.mode("overwrite").parquet(paths["association_rules"])
    model.write().overwrite().save(paths["model"])
    if experiments is not None:
        spark.createDataFrame(experiments).write.mode("overwrite").parquet(
            paths["tuning"]
        )
    metrics = {
        "min_support": float(min_support),
        "min_confidence": float(min_confidence),
        "num_partitions": int(num_partitions),
        "training_baskets": baskets.filter(F.col("split") == TRAIN).count(),
        "frequent_itemset_count": itemsets.count(),
        "association_rule_count": rules.count(),
        "validation": validation,
        "tuning_enabled": bool(run_tuning),
        "spark_version": spark.version,
        "elapsed_seconds": round(time.perf_counter() - started, 2),
        "paths": paths,
    }
    spark.createDataFrame([(json.dumps(metrics, sort_keys=True),)], ["value"]).coalesce(
        1
    ).write.mode("overwrite").text(paths["metrics"])
    print(json.dumps(metrics, indent=2, sort_keys=True))
    return {
        "model": model,
        "metrics": metrics,
        "paths": paths,
        "association_rules": rules,
        "frequent_itemsets": itemsets,
        "experiments": experiments,
    }
