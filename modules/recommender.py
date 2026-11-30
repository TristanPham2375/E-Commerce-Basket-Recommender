"""Module 5: shopping-cart recommendations, evaluation, and integration.

Consumes Module 2's persisted basket/product Parquet datasets and Module 3's
FP-Growth association rules. Ranks product suggestions for a shopping cart,
evaluates them against held-out items, and supports reproducible demonstrations.

Original contributor's AI disclosure: Google and Claude were used for
assistance; Claude helped structure recommendation retrieval and CLI/demo
integration. The contributor reported reviewing and testing the results.
"""

import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.storagelevel import StorageLevel

from fpgrowth import evaluation_probes


def load_rules(spark, rules_path):
    return spark.read.parquet(rules_path)


def load_products(spark, products_path):
    return spark.read.parquet(products_path)


def load_baskets(spark, baskets_path, split, min_items=2):
    baskets = spark.read.parquet(baskets_path).filter(F.col("split") == split)
    return (
        baskets
        .withColumn(
            "items",
            F.expr("filter(transform(items, x -> cast(x as int)), x -> x is not null)"),
        )
        .filter(F.size("items") >= min_items)
    )


def _scored(rules):
    """Normalize FP-Growth rule IDs to integers before matching shopping carts.

    Spark MLlib outputs array<int>; the initial standalone unit tests used
    array<string>. This adapter accepts either representation and prevents
    array_except / array_intersect from receiving incompatible element types.
    """
    return (
        rules
        .withColumn(
            "antecedent",
            F.expr("transform(antecedent, x -> cast(x as int))"),
        )
        .withColumn(
            "consequent",
            F.expr("transform(consequent, x -> cast(x as int))"),
        )
        .withColumn("score", F.col("confidence") * F.col("lift"))
    )


def recommend(rules, products, cart_items, top_k=10):
    if not cart_items:
        raise ValueError("cart_items must not be empty")
    # Match the integer IDs stored in the actual ETL and FP-Growth outputs.
    cart = F.array(*[F.lit(int(item)) for item in cart_items])
    candidates = (
        _scored(rules)
        .filter(F.size(F.array_except("antecedent", cart)) == 0)
        .withColumn("recommended_items", F.array_except("consequent", cart))
        .filter(F.size("recommended_items") > 0)
        .withColumn("product_id", F.explode("recommended_items"))
        .withColumn("product_id", F.col("product_id").cast("int"))
        .groupBy("product_id")
        # A product can be suggested by several matching rules. Select ONE
        # highest-scoring rule rather than taking independent maxima of its
        # confidence, lift and score (which may come from different rules).
        # Spark compares structs lexicographically: score is the primary key.
        .agg(F.max(F.struct("score", "confidence", "lift")).alias("best_rule"))
        .select("product_id", "best_rule.*")
    )
    return (
        candidates.join(products, "product_id")
        .select("product_id", "product_name", "aisle", "department", "confidence", "lift", "score")
        # Deterministic product-ID tie-break makes top-K repeatable.
        .orderBy(F.desc("score"), F.desc("confidence"), F.desc("lift"), F.asc("product_id"))
        .limit(top_k)
    )


def qualitative_samples(rules, products, baskets, n=5, top_k=5, split="evaluation"):
    """Show deterministic-holdout examples from the same protocol as Module 3.

    The sampled order IDs are reproducible. The *hidden* item is selected by
    Module 3's order-ID hash, not by the final position in an ID-sorted basket.
    Collects only n sample carts to the driver for the demonstration.
    """
    if not isinstance(n, int) or n <= 0:
        raise ValueError("n must be a positive integer")

    probes = evaluation_probes(baskets, split=split)
    rows = probes.orderBy(F.rand(seed=42)).limit(n).collect()

    samples = []
    for row in rows:
        cart = [int(item) for item in row["items"]]
        hidden = int(row["heldout"])
        recs = recommend(rules, products, cart, top_k=top_k).collect()
        recommended_ids = {int(r["product_id"]) for r in recs}
        samples.append({
            "order_id": int(row["order_id"]),
            "cart_size": len(cart),
            "cart_product_ids": cart,
            "held_out_item": hidden,
            "recommended_product_ids": [int(r["product_id"]) for r in recs],
            "recommended_names": [r["product_name"] for r in recs],
            "hit": hidden in recommended_ids,
        })
    return samples


def evaluate(
    rules, products, baskets, k_values=(5, 10, 20),
    eval_fraction=1.0, split="evaluation"
):
    """Evaluate ranked rules against the SAME one-item holdout as Module 3.

    The split must be 'validation' or 'evaluation'; 'train' is never assessed.
    For each future basket with >=2 unique products, hold out one item using
    Module 3's deterministic hash. Rank distinct recommendations for the
    remaining cart by the serving score (confidence * lift).

    HitRate@K: share of eligible baskets with the hidden item in the top K.
    Recall@K: same as HitRate@K under a single hidden item per basket.
    Recommendation coverage: share of baskets with >=1 top-K prediction.
    Catalog coverage: share of catalog product IDs appearing in any top-K list.

    Match rules by an exploded-cart-item equijoin, then verify the FULL
    antecedent: do not compute a costly cart-by-all-rules cross-join.
    """
    k_values = tuple(k_values)
    if (not k_values or
        any(not isinstance(k, int) or isinstance(k, bool) or k <= 0
            for k in k_values)):
        raise ValueError("k_values must contain positive integer values")
    if not 0 < eval_fraction <= 1:
        raise ValueError("eval_fraction must be in (0, 1]")

    probes = evaluation_probes(baskets, split=split).select(
        "order_id", "items", "heldout"
    )
    if eval_fraction < 1.0:
        probes = probes.sample(fraction=eval_fraction, seed=42)

    probes = probes.persist(StorageLevel.MEMORY_AND_DISK)
    ranked = None
    try:
        total_baskets = probes.count()
        if total_baskets == 0:
            raise ValueError("no eligible baskets available for evaluation")

        # Match only catalog products, exactly as the serving function does.
        catalog_ids = products.select("product_id").distinct()
        catalog_size = catalog_ids.count()

        scored = _scored(rules).filter(F.size("antecedent") > 0)
        anchored_rules = F.broadcast(scored.select(
            F.element_at("antecedent", 1).alias("_anchor"),
            "antecedent", "consequent", "score", "confidence", "lift"
        ))
        cart_items = probes.select(
            "order_id", "items", "heldout",
            F.explode("items").alias("_anchor")
        )

        # Each applicable rule must match its anchor AND all antecedent IDs.
        candidates = (
            cart_items.join(anchored_rules, "_anchor", "inner")
            .filter(F.size(F.array_except("antecedent", "items")) == 0)
            .select(
                "order_id", "heldout", "score", "confidence", "lift",
                F.explode(F.array_except("consequent", "items")).alias("product_id")
            )
            .join(F.broadcast(catalog_ids), "product_id", "inner")
            .groupBy("order_id", "heldout", "product_id")
            # A candidate's score, confidence and lift belong to one rule.
            .agg(F.max(F.struct("score", "confidence", "lift")).alias("best_rule"))
            .select("order_id", "heldout", "product_id", "best_rule.*")
        )

        # Use the exact same ranking keys as recommend() for reproducibility.
        order = Window.partitionBy("order_id").orderBy(
            F.desc("score"), F.desc("confidence"), F.desc("lift"),
            F.asc("product_id")
        )
        ranked = (
            candidates.withColumn("rank", F.row_number().over(order))
            .filter(F.col("rank") <= max(k_values))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        ranked.count()  # Materialize once rather than recomputing each K.

        results = {}
        for k in k_values:
            top_k = ranked.filter(F.col("rank") <= k)
            per_cart = (
                probes.select("order_id")
                .join(
                    top_k.groupBy("order_id").agg(
                        F.count("*").alias("prediction_count"),
                        F.max((F.col("product_id") == F.col("heldout")).cast("int")).alias("hit")
                    ),
                    "order_id", "left"
                )
                .fillna({"prediction_count": 0, "hit": 0})
            )
            counts = per_cart.agg(
                F.sum("hit").alias("hits"),
                F.sum((F.col("prediction_count") > 0).cast("int")).alias("covered")
            ).first()
            hits = int(counts["hits"] or 0)
            covered = int(counts["covered"] or 0)
            unique_products = top_k.select("product_id").distinct().count()
            catalog_coverage = unique_products / catalog_size if catalog_size else 0.0

            results[k] = {
                "hit_rate": hits / total_baskets,
                "recall": hits / total_baskets,  # Exactly one hidden target.
                "recommendation_coverage": covered / total_baskets,
                "catalog_coverage": catalog_coverage,
                "coverage": catalog_coverage,  # Backward-compatible alias.
                "hit_baskets": hits,
                "covered_baskets": covered,
            }

        results["evaluated_baskets"] = total_baskets
        results["split"] = split
        results["holdout_method"] = "deterministic one-item holdout"
        return results
    finally:
        if ranked is not None:
            ranked.unpersist()
        probes.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Recommendation serving, evaluation and demo")
    parser.add_argument("--rules", required=True)
    parser.add_argument("--products", required=True)
    parser.add_argument("--baskets", required=True)
    parser.add_argument("--split", default="evaluation")
    parser.add_argument("--eval-fraction", type=float, default=1.0)
    parser.add_argument("--cart", nargs="+", type=int)
    parser.add_argument("--top-k", type=int, default=10)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("CP422-Recommender-Serving").getOrCreate()
    try:
        rules = load_rules(spark, args.rules)
        products = load_products(spark, args.products)
        baskets = load_baskets(spark, args.baskets, args.split)

        metrics = evaluate(rules, products, baskets, eval_fraction=args.eval_fraction, split=args.split)
        print(json.dumps(metrics, indent=2, sort_keys=True))

        for sample in qualitative_samples(rules, products, baskets, split=args.split):
            print(json.dumps(sample, indent=2))

        if args.cart:
            recommend(rules, products, args.cart, args.top_k).show(args.top_k, truncate=False)
    finally:
        spark.stop()
