# AI assistance: OpenAI ChatGPT, 2026-11-28 (refactor of Member 2's
# Codex-assisted ETL). Human review and full-cluster testing are required.
# Upstream: modules/member2_etl.py (preserved in Git history).
"""Distributed Instacart ingestion, validation, basket construction and evaluation data.

No Pandas conversion: all large-data transformations are Spark operations.
Training uses prior orders only; labeled future orders are reserved for evaluation.
"""

import json
import time
from functools import reduce
from urllib.parse import urlsplit

from pyspark.sql import functions as F
from pyspark.sql import SparkSession


RAW_SCHEMAS = {
    "orders": "order_id long, user_id long, eval_set string, order_number int, order_dow int, order_hour_of_day int, days_since_prior_order double",
    "order_products__prior": "order_id long, product_id int, add_to_cart_order int, reordered int",
    "order_products__train": "order_id long, product_id int, add_to_cart_order int, reordered int",
    "products": "product_id int, product_name string, aisle_id int, department_id int",
    "aisles": "aisle_id int, aisle string",
    "departments": "department_id int, department string",
}

TRAIN_SPLIT = "train"
VALIDATION_SPLIT = "validation"
EVALUATION_SPLIT = "evaluation"


def read_raw_tables(spark: SparkSession, raw_root: str) -> dict:
    """Load all six original Instacart CSVs from HDFS (or a test filesystem)."""
    if not raw_root:
        raise ValueError("raw_root must be a nonempty directory URI")
    return {
        name: (
            spark.read.option("header", "true")
            .option("enforceSchema", "false")
            .option("mode", "FAILFAST")
            .option("escape", '"')
            .option("multiLine", "true" if name == "products" else "false")
            .schema(schema)
            .csv(raw_root.rstrip("/") + "/" + name + ".csv")
        )
        for name, schema in RAW_SCHEMAS.items()
    }


def _and(*conditions):
    return reduce(lambda left, right: left & right, conditions)


def _positive(*names):
    return _and(*(F.col(name) > 0 for name in names))


def _named(name):
    return F.length(F.trim(F.col(name))) > 0


def _clean(df, condition, table_name, key_columns, metrics):
    """Count invalid/exact-duplicate rows; reject ambiguous dimension keys."""
    raw_count = df.count()
    valid = df.filter(F.coalesce(condition, F.lit(False)))
    valid_count = valid.count()
    distinct = valid.dropDuplicates()
    distinct_count = distinct.count()

    metrics[table_name] = {
        "raw_rows": raw_count,
        "invalid_rows": raw_count - valid_count,
        "exact_duplicates_removed": valid_count - distinct_count,
        "clean_rows": distinct_count,
    }
    if not distinct_count:
        raise ValueError(table_name + ": no valid records")
    if key_columns and (
        distinct.groupBy(*key_columns)
        .count().filter(F.col("count") > 1).limit(1).count()
    ):
        raise ValueError(table_name + ": conflicting duplicate keys " + str(key_columns))
    return distinct


def _check_foreign_key(child, parent, key, name, metrics):
    missing = child.join(F.broadcast(parent.select(key).distinct()), key, "left_anti").count() if name in (
        "unmatched_aisles", "unmatched_departments", "unmatched_products"
    ) else child.join(parent.select(key).distinct(), key, "left_anti").count()
    metrics[name] = missing
    if missing:
        raise ValueError(name + ": " + str(missing) + " unmatched " + key + " record(s)")


def make_baskets(transactions):
    """One sorted, deduplicated product-ID array per order."""
    return (
        transactions.groupBy("order_id", "user_id", "order_number", "split")
        .agg(F.sort_array(F.collect_set("product_id")).alias("items"))
    )


def build_etl_datasets(tables: dict, validation_fraction: float = 0.20) -> dict:
    """Construct lazy Spark DataFrames and audit counts.

    Prior purchases are the ONLY training baskets.
    Official Instacart 'train' purchases are future, labeled orders and NEVER
    enter model training. They are separated by a stable user-level hash.
    The Instacart 'test' orders have no provided labels and are excluded.
    """
    if not (0 < validation_fraction < 1):
        raise ValueError("validation_fraction must be strictly between 0 and 1")
    missing = set(RAW_SCHEMAS) - set(tables)
    if missing:
        raise ValueError("Missing raw tables: " + ", ".join(sorted(missing)))
    metrics = {}

    orders = _clean(
        tables["orders"],
        _and(
            _positive("order_id", "user_id", "order_number"),
            F.col("eval_set").isin("prior", "train", "test"),
            F.col("order_dow").between(0, 6),
            F.col("order_hour_of_day").between(0, 23),
            (
                (F.col("order_number") == 1) & F.col("days_since_prior_order").isNull()
            ) | (
                (F.col("order_number") > 1)
                & F.col("days_since_prior_order").between(0, 30)
                & ~F.isnan(F.col("days_since_prior_order"))
            ),
        ),
        "orders", ["order_id"], metrics,
    )
    if orders.groupBy("user_id", "order_number").count().filter("count > 1").limit(1).count():
        raise ValueError("orders: duplicate user/order_number combinations")

    products = _clean(
        tables["products"],
        _positive("product_id", "aisle_id", "department_id") & _named("product_name"),
        "products", ["product_id"], metrics,
    )
    aisles = _clean(tables["aisles"], _positive("aisle_id") & _named("aisle"),
                    "aisles", ["aisle_id"], metrics)
    departments = _clean(tables["departments"], _positive("department_id") & _named("department"),
                         "departments", ["department_id"], metrics)

    def purchase_condition():
        return (
            _positive("order_id", "product_id", "add_to_cart_order")
            & F.col("reordered").isin(0, 1)
        )

    prior_purchases = _clean(
        tables["order_products__prior"], purchase_condition(),
        "order_products__prior", None, metrics,
    )
    future_purchases = _clean(
        tables["order_products__train"], purchase_condition(),
        "order_products__train", None, metrics,
    )

    prior_pairs = prior_purchases.select("order_id", "product_id").dropDuplicates()
    future_pairs = future_purchases.select("order_id", "product_id").dropDuplicates()
    prior_pair_count = prior_pairs.count()
    future_pair_count = future_pairs.count()
    metrics["prior_duplicate_pairs_removed"] = (
        metrics["order_products__prior"]["clean_rows"] - prior_pair_count
    )
    metrics["future_duplicate_pairs_removed"] = (
        metrics["order_products__train"]["clean_rows"] - future_pair_count
    )

    _check_foreign_key(products, aisles, "aisle_id", "unmatched_aisles", metrics)
    _check_foreign_key(products, departments, "department_id", "unmatched_departments", metrics)

    catalog = (
        products.join(F.broadcast(aisles), "aisle_id")
        .join(F.broadcast(departments), "department_id")
        .select("product_id", "product_name", "aisle_id", "aisle",
                "department_id", "department")
    )
    prior_orders = orders.filter(F.col("eval_set") == "prior").drop("eval_set")
    future_orders = orders.filter(F.col("eval_set") == "train").drop("eval_set")

    _check_foreign_key(prior_pairs, catalog, "product_id", "unmatched_prior_products", metrics)
    _check_foreign_key(future_pairs, catalog, "product_id", "unmatched_future_products", metrics)
    _check_foreign_key(prior_pairs, prior_orders, "order_id", "unmatched_prior_orders", metrics)
    _check_foreign_key(future_pairs, future_orders, "order_id", "unmatched_future_orders", metrics)

    for name, order_df, pair_df in (
        ("prior_orders_without_items", prior_orders, prior_pairs),
        ("future_orders_without_items", future_orders, future_pairs),
    ):
        unrepresented = (
            order_df.select("order_id")
            .join(pair_df.select("order_id").distinct(), "order_id", "left_anti")
            .count()
        )
        metrics[name] = unrepresented
        if unrepresented:
            raise ValueError(name + ": " + str(unrepresented) + " orders")

    prior_transactions = (
        prior_pairs.join(prior_orders, "order_id")
        .withColumn("split", F.lit(TRAIN_SPLIT))
    )
    threshold = int(validation_fraction * 10000)
    future_transactions = (
        future_pairs.join(future_orders, "order_id")
        .withColumn(
            "split",
            F.when(
                F.pmod(F.xxhash64("user_id"), F.lit(10000)) < threshold,
                F.lit(VALIDATION_SPLIT),
            ).otherwise(F.lit(EVALUATION_SPLIT)),
        )
    )
    transactions = (
        prior_transactions.unionByName(future_transactions)
        .join(F.broadcast(catalog), "product_id")
        .select(
            "order_id", "user_id", "product_id", "product_name",
            "aisle_id", "aisle", "department_id", "department",
            "order_number", "order_dow", "order_hour_of_day",
            "days_since_prior_order", "split",
        )
    )
    metrics["expected_transaction_rows"] = prior_pair_count + future_pair_count
    metrics["validation_fraction"] = validation_fraction
    metrics["split_policy"] = (
        "Prior transactions train only; labeled future transactions "
        "split by deterministic xxhash64(user_id); unlabeled test excluded"
    )
    metrics["catalog_products"] = metrics["products"]["clean_rows"]

    return {
        "transactions": transactions,
        "baskets": make_baskets(transactions),
        "products": catalog,
        "metrics": metrics,
    }


def _check_output_location(raw_root: str, output_root: str):
    """Never permit overwrites of input files or broad filesystem roots."""
    src, dst = urlsplit(raw_root.rstrip("/")), urlsplit(output_root.rstrip("/"))
    if not dst.path or dst.path in ("/", "/cp422", "/cp422/raw", "/cp422/processed"):
        raise ValueError("Refusing unsafe output_root: " + output_root)
    if src.scheme != dst.scheme or src.netloc != dst.netloc:
        return
    if dst.path == src.path or src.path.startswith(dst.path.rstrip("/") + "/") or dst.path.startswith(src.path.rstrip("/") + "/"):
        raise ValueError("Output path cannot overlap the input dataset directory")


def run_etl(
    spark: SparkSession,
    raw_root: str,
    output_root: str,
    validation_fraction: float = 0.20,
) -> dict:
    """Execute ETL and write replaceable, reproducible Parquet outputs.

    Overwrites only the named datasets under output_root, never raw CSV files.
    If interrupted, rerun to replace partial outputs and finish metrics last.
    """
    _check_output_location(raw_root, output_root)
    started = time.perf_counter()
    result = build_etl_datasets(read_raw_tables(spark, raw_root), validation_fraction)
    base = output_root.rstrip("/")
    paths = {name: base + "/" + name for name in
             ("transactions", "baskets", "products", "metrics")}

    # Materialize the expensive joins ONCE and use Parquet for downstream baskets.
    result["transactions"].write.mode("overwrite").partitionBy("split").parquet(paths["transactions"])
    transactions = spark.read.parquet(paths["transactions"])
    if transactions.count() != result["metrics"]["expected_transaction_rows"]:
        raise ValueError("Transaction count changed after dimension/order joins")

    make_baskets(transactions).write.mode("overwrite").partitionBy("split").parquet(paths["baskets"])
    result["products"].write.mode("overwrite").parquet(paths["products"])

    baskets = spark.read.parquet(paths["baskets"])
    counts = {row["split"]: row["count"] for row in baskets.groupBy("split").count().collect()}
    if not counts.get(TRAIN_SPLIT) or not counts.get(VALIDATION_SPLIT) or not counts.get(EVALUATION_SPLIT):
        raise ValueError("Expected train, validation, and evaluation baskets; found " + repr(counts))

    metrics = result["metrics"]
    metrics.update(
        raw_root=raw_root, paths=paths, spark_version=spark.version,
        baskets_by_split=counts, basket_count=sum(counts.values()),
        transaction_rows=metrics["expected_transaction_rows"],
        elapsed_seconds=round(time.perf_counter() - started, 2),
    )
    spark.createDataFrame([(json.dumps(metrics, sort_keys=True),)], ["value"]).coalesce(1).write.mode(
        "overwrite"
    ).text(paths["metrics"])

    for name in ("transactions", "baskets", "products"):
        df = spark.read.parquet(paths[name])
        df.createOrReplaceTempView("etl_" + name)
        # Compatibility with Member 2's original handoff naming.
        df.createOrReplaceTempView("m2_" + name)

    print(json.dumps(metrics, indent=2, sort_keys=True))
    return {"metrics": metrics, "paths": paths,
            "transactions": spark.table("etl_transactions"),
            "baskets": spark.table("etl_baskets"),
            "products": spark.table("etl_products")}


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Distributed Instacart ETL")
    parser.add_argument("--raw", required=True, help="HDFS/raw input directory")
    parser.add_argument("--output", required=True, help="Dedicated processed ETL directory")
    parser.add_argument("--validation-fraction", type=float, default=0.20)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("CP422-Instacart-ETL").getOrCreate()
    try:
        run_etl(spark, args.raw, args.output, args.validation_fraction)
    finally:
        spark.stop()
