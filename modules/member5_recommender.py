"""Member 5: recommendation serving, evaluation and end-to-end integration.

# AI assistance: google, Claude
# Assistance: Claude helped structure the recommendation retrieval, 
CLI/demo integration and it was all human reviewd and tested

Consumes Member 2's basket/product Parquet output and Member 3's FP-Growth
association rules. Turns a shopping cart into ranked product recommendations,
measures rule quality against held-out basket items, and runs a sample
checkout demo end to end.
"""

import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def load_rules(spark, rules_path):
    return spark.read.parquet(rules_path)


def load_products(spark, products_path):
    return spark.read.parquet(products_path)


def load_baskets(spark, baskets_path, split, min_items=4):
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


def qualitative_samples(rules, products, baskets, n=5, top_k=5):
    rows = baskets.orderBy(F.rand(seed=42)).limit(n).collect()
    samples = []
    for row in rows:
        cart = row["items"][:-1]
        hidden = row["items"][-1]
        recs = recommend(rules, products, [int(i) for i in cart], top_k).collect()
        recommended_ids = {r["product_id"] for r in recs}
        samples.append({
            "order_id": row["order_id"],
            "cart_size": len(cart),
            "held_out_item": int(hidden),
            "recommended_product_ids": sorted(recommended_ids),
            "recommended_names": [r["product_name"] for r in recs],
            "hit": int(hidden) in recommended_ids,
        })
    return samples


def evaluate(rules, products, baskets, k_values=(5, 10, 20), eval_fraction=1.0):
    if baskets.rdd.isEmpty():
        raise ValueError("no baskets available for evaluation")
    if eval_fraction < 1.0:
        baskets = baskets.sample(fraction=eval_fraction, seed=42)

    max_k = max(k_values)
    catalog_size = products.select("product_id").distinct().count()

    split_point = F.ceil(F.size("items") / 2).cast("int")
    carts = baskets.select(
        "order_id",
        F.slice("items", 1, F.size("items") - split_point).alias("cart_items"),
        F.slice("items", F.size("items") - split_point + 1, split_point).alias("hidden_items"),
    )
    total_baskets = carts.count()

    scored_rules = F.broadcast(_scored(rules))
    candidates = (
        carts.crossJoin(scored_rules)
        .filter(F.size(F.array_intersect("antecedent", "cart_items")) == F.size("antecedent"))
        .withColumn("recommended_items", F.array_except("consequent", "cart_items"))
        .filter(F.size("recommended_items") > 0)
        .withColumn("product_id", F.explode("recommended_items"))
        .groupBy("order_id", "hidden_items", "product_id")
        .agg(F.max("score").alias("score"))
    )
    window = Window.partitionBy("order_id").orderBy(F.desc("score"))
    ranked = (
        candidates.withColumn("rank", F.row_number().over(window))
        .filter(F.col("rank") <= max_k)
        .withColumn("is_hidden", F.expr("array_contains(hidden_items, product_id)"))
        .persist()
    )

    results = {}
    for k in k_values:
        at_k = ranked.filter(F.col("rank") <= k)
        per_basket = (
            carts.join(
                at_k.groupBy("order_id").agg(
                    F.sum(F.col("is_hidden").cast("int")).alias("hits"),
                    F.max(F.col("is_hidden").cast("int")).alias("any_hit"),
                ),
                "order_id", "left",
            )
            .withColumn("hits", F.coalesce(F.col("hits"), F.lit(0)))
            .withColumn("any_hit", F.coalesce(F.col("any_hit"), F.lit(0)))
            .withColumn("recall", F.col("hits") / F.size("hidden_items"))
        )
        agg = per_basket.agg(F.avg("any_hit").alias("hit_rate"), F.avg("recall").alias("recall")).first()
        distinct_recommended = at_k.select("product_id").distinct().count()
        results[k] = {
            "hit_rate": float(agg["hit_rate"] or 0.0),
            "recall": float(agg["recall"] or 0.0),
            "coverage": distinct_recommended / catalog_size if catalog_size else 0.0,
        }
    ranked.unpersist()
    results["evaluated_baskets"] = total_baskets
    return results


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

        metrics = evaluate(rules, products, baskets, eval_fraction=args.eval_fraction)
        print(json.dumps(metrics, indent=2, sort_keys=True))

        for sample in qualitative_samples(rules, products, baskets):
            print(json.dumps(sample, indent=2))

        if args.cart:
            recommend(rules, products, args.cart, args.top_k).show(args.top_k, truncate=False)
    finally:
        spark.stop()
