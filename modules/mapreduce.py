"""Module 4: two-stage Hadoop Streaming Apriori-style frequent-pair baseline.

Adapted from the team's original MapReduce implementation. The four mapper/
reducer programs remain in modules/mapreduce_streaming/ and are shipped to YARN
with Hadoop Streaming's -files argument.

IMPORTING THIS MODULE DOES NOT start Spark, mutate HDFS, create local files,
or stop any Spark session. Call the stages explicitly from the master notebook.
"""

from dataclasses import dataclass
import glob
import json
import math
import posixpath
import os
from pathlib import Path
import shutil
import subprocess
import time

from pyspark.sql import functions as F


# Match the saved final Module 3 model, not its earlier tuning experiments.
MIN_SUPPORT = 0.005
MIN_CONF = 0.10
SAMPLE_FRACTION = 1.0  # Full training split by default; 0.1 is a *dry run only*.
NUM_REDUCERS = 2

HDFS = "hdfs://spark-master:9000"
BASKETS_PARQUET = HDFS + "/cp422/processed/etl/baskets"
MODEL_ROOT = HDFS + "/cp422/models/fpgrowth_support_005_conf_010"
# Our dedicated directory: safe to replace without touching raw/ETL/model data.
MR_OUTPUT_ROOT = "/cp422/output/mapreduce"

STREAMING_SOURCE_DIR = Path(__file__).resolve().parent / "mapreduce_streaming"
STREAMING_SCRIPTS = ("mapper1.py", "sum_reducer.py", "mapper2.py", "pair_reducer.py")


@dataclass(frozen=True)
class MapReduceConfig:
    """Parameters and I/O roots shared by the export and Hadoop stages."""

    min_support: float = MIN_SUPPORT
    min_confidence: float = MIN_CONF
    sample_fraction: float = SAMPLE_FRACTION
    num_reducers: int = NUM_REDUCERS
    hdfs_uri: str = HDFS
    baskets_path: str = BASKETS_PARQUET
    model_root: str = MODEL_ROOT
    output_root: str = MR_OUTPUT_ROOT
    work_dir: str = os.environ.get("MR_SCRIPT_DIR", "/home/myuser/mr_scripts")

    def __post_init__(self):
        if not 0 < self.min_support <= 1:
            raise ValueError("min_support must be in (0, 1]")
        if not 0 <= self.min_confidence <= 1:
            raise ValueError("min_confidence must be in [0, 1]")
        if not 0 < self.sample_fraction <= 1:
            raise ValueError("sample_fraction must be in (0, 1]")
        if type(self.num_reducers) is not int or self.num_reducers < 1:
            raise ValueError("num_reducers must be a positive integer")
        # Never allow Hadoop cleanup to delete raw files, processed ETL data,
        # the trained FP-Growth model, or an entire top-level HDFS directory.
        normalized = posixpath.normpath(self.output_root)
        if (
            normalized != self.output_root.rstrip("/")
            or not normalized.startswith("/cp422/output/")
            or normalized == "/cp422/output"
        ):
            raise ValueError("output_root must be a normalized path within /cp422/output/")
        if not self.hdfs_uri.startswith("hdfs://"):
            raise ValueError("hdfs_uri must be an HDFS URI")

    @property
    def input_path(self):
        return self.output_root.rstrip("/") + "/baskets_txt"

    @property
    def stage1_path(self):
        return self.output_root.rstrip("/") + "/stage1_items"

    @property
    def stage2_path(self):
        return self.output_root.rstrip("/") + "/stage2_pairs"


def prepare_training_input(spark, config=None):
    """Export only historical training baskets for Hadoop Streaming.

    Spark FP-Growth trains on the identical train split with deduplicated,
    non-null integer product IDs. Count the *persisted export* so the minimum
    frequency threshold uses the actual number of records Hadoop receives.

    Returns a small metadata dict; does not run Hadoop or stop Spark.
    """
    cfg = config or MapReduceConfig()
    baskets = spark.read.parquet(cfg.baskets_path).filter(F.col("split") == "train")
    baskets = baskets.withColumn(
        "items", F.expr("array_sort(array_distinct(filter(items, x -> x is not null)))")
    ).filter(F.size("items") > 0)

    if cfg.sample_fraction < 1.0:
        baskets = baskets.sample(withReplacement=False, fraction=cfg.sample_fraction, seed=42)

    rows = baskets.select(
        F.concat_ws(
            "\t",
            F.col("order_id").cast("string"),
            F.concat_ws(",", F.col("items").cast("array<string>"))
        ).alias("value")
    )
    export_path = cfg.hdfs_uri + cfg.input_path
    rows.write.mode("overwrite").text(export_path)
    n_baskets = spark.read.text(export_path).count()
    if n_baskets <= 0:
        raise ValueError("No training baskets were exported")

    min_count = math.ceil(cfg.min_support * n_baskets)
    return {
        "baskets": n_baskets,
        "min_count": min_count,
        "sample_fraction": cfg.sample_fraction,
        "min_support": cfg.min_support,
        "min_confidence": cfg.min_confidence,
        "input_path": cfg.input_path,
    }


def _run_command(args, cwd=None):
    """Run a real Hadoop/HDFS command, never through a shell interpreter."""
    start = time.perf_counter()
    outcome = subprocess.run(
        list(args), cwd=cwd, check=False, capture_output=True, text=True
    )
    elapsed = time.perf_counter() - start
    if outcome.returncode:
        detail = ((outcome.stdout or "") + (outcome.stderr or ""))[-2500:]
        raise RuntimeError(
            f"Command failed ({outcome.returncode}): {args[:4]!r}\n{detail}"
        )
    return elapsed, (outcome.stdout or "") + (outcome.stderr or "")


def _copy_scripts(work_dir):
    """Materialize only disposable copies; source scripts stay in Git."""
    directory = Path(work_dir)
    directory.mkdir(parents=True, exist_ok=True)
    for filename in STREAMING_SCRIPTS:
        source = STREAMING_SOURCE_DIR / filename
        if not source.is_file():
            raise FileNotFoundError(f"Missing Hadoop Streaming script: {source}")
        target = directory / filename
        if source.resolve() != target.resolve():
            shutil.copyfile(source, target)
    return directory


def _hadoop_bin(name):
    """Resolve Hadoop commands via HADOOP_HOME rather than relying on PATH.

    Docker/Jupyter shells may have HADOOP_HOME set without adding its bin/
    directory to PATH. A system-installed Hadoop without HADOOP_HOME remains
    supported through shutil.which().
    """
    if name not in ("hadoop", "hdfs"):
        raise ValueError(f"Unsupported Hadoop executable: {name}")
    hadoop_home = os.environ.get("HADOOP_HOME")
    if hadoop_home:
        executable = Path(hadoop_home) / "bin" / name
        if not executable.is_file():
            raise FileNotFoundError(
                f"Hadoop executable missing: {executable}"
            )
        return str(executable)
    executable = shutil.which(name)
    if executable is None:
        raise FileNotFoundError(
            f"Cannot find {name}; set HADOOP_HOME or add Hadoop bin/ to PATH"
        )
    return executable


def _streaming_jar():
    hadoop_home = os.environ.get("HADOOP_HOME", "/opt/hadoop")
    jars = sorted(glob.glob(
        str(Path(hadoop_home) / "share/hadoop/tools/lib/hadoop-streaming-*.jar")
    ))
    if not jars:
        raise FileNotFoundError(f"Hadoop Streaming jar not found under {hadoop_home}")
    return jars[0]


def run_hadoop_streaming(export_metadata, config=None):
    """Run two real YARN/Hadoop Streaming stages against the exported text.

    Caller must ensure adequate YARN capacity. This function does NOT start
    Spark or call spark.stop(). On the one-worker setup, finish/stop the Spark
    application explicitly before launching these Hadoop jobs.

    Only stage output subdirectories are removed before replacing results.
    Do not compare a sample run with the saved full-data FP-Growth artifacts.
    """
    cfg = config or MapReduceConfig()
    n_baskets = export_metadata["baskets"]
    expected_count = math.ceil(cfg.min_support * n_baskets)
    if export_metadata.get("min_count") != expected_count:
        raise ValueError("Export support threshold does not match configuration")
    if export_metadata.get("sample_fraction") != cfg.sample_fraction:
        raise ValueError("Export sampling does not match configuration")
    if export_metadata.get("input_path") != cfg.input_path:
        raise ValueError("Export HDFS path does not match configuration")

    work = _copy_scripts(cfg.work_dir)
    jar = _streaming_jar()
    for output in (cfg.stage1_path, cfg.stage2_path):
        _run_command([_hadoop_bin("hdfs"), "dfs", "-rm", "-r", "-f", output])

    cmd_prefix = [_hadoop_bin("hadoop"), "jar", jar]
    stage1 = cmd_prefix + [
        "-D", "mapreduce.job.name=cp422_stage1_items",
        "-D", f"mapreduce.job.reduces={cfg.num_reducers}",
        "-files", "mapper1.py,sum_reducer.py",
        "-mapper", "python3 mapper1.py",
        "-combiner", "python3 sum_reducer.py 0",
        "-reducer", f"python3 sum_reducer.py {expected_count}",
        "-input", cfg.input_path, "-output", cfg.stage1_path,
    ]
    stage1_sec, _ = _run_command(stage1, cwd=work)

    counts_file = work / "item_counts.tsv"
    counts_file.unlink(missing_ok=True)
    (work / ".item_counts.tsv.crc").unlink(missing_ok=True)
    _run_command([
        _hadoop_bin("hdfs"), "dfs", "-getmerge", cfg.stage1_path, "item_counts.tsv"
    ], cwd=work)

    # A stage missing/shuffling the special basket count would produce
    # incorrect support, confidence, and lift even if pair totals looked right.
    counts = {}
    for line in counts_file.read_text().splitlines():
        key, value = line.split("\t")
        if key in counts:
            raise ValueError(f"Duplicate Stage 1 key: {key}")
        counts[key] = int(value)
    if counts.get("__BASKETS__") != n_baskets:
        raise ValueError("Stage 1 basket count differs from Spark export")
    if not any(k != "__BASKETS__" for k in counts):
        raise ValueError("No frequent items found; cannot run Stage 2")

    stage2 = cmd_prefix + [
        "-D", "mapreduce.job.name=cp422_stage2_pairs",
        "-D", f"mapreduce.job.reduces={cfg.num_reducers}",
        "-files", "mapper2.py,sum_reducer.py,pair_reducer.py,item_counts.tsv",
        "-mapper", "python3 mapper2.py",
        "-combiner", "python3 sum_reducer.py 0",
        "-reducer", f"python3 pair_reducer.py {expected_count}",
        "-input", cfg.input_path, "-output", cfg.stage2_path,
    ]
    stage2_sec, _ = _run_command(stage2, cwd=work)

    return {
        **dict(export_metadata),
        "stage1_seconds": stage1_sec,
        "stage2_seconds": stage2_sec,
        "total_mining_seconds": stage1_sec + stage2_sec,
        "frequent_items": len(counts) - 1,
        "stage1_path": cfg.stage1_path,
        "stage2_path": cfg.stage2_path,
        "algorithm": "two-stage Hadoop Streaming Apriori frequent pairs",
    }


def load_pair_results(spark, config=None):
    """Load Hadoop Stage 2 results back into Spark, without side effects."""
    cfg = config or MapReduceConfig()
    schema = (
        "item_a string, item_b string, pair_count long, support double, "
        "conf_a_to_b double, conf_b_to_a double, lift double"
    )
    return (
        spark.read.option("sep", "\t").schema(schema)
        .csv(cfg.hdfs_uri + cfg.stage2_path)
    )


def compare_pair_records(
    mr_records, fpg_itemset_records, fpg_rule_records,
    n_baskets, min_confidence=MIN_CONF
):
    """Validate pair counts, support, confidence, lift, and directional rules.

    Pure Python, so unit tests need no running Spark/Hadoop cluster. The
    already-mined itemsets and rules are intentionally small at our support
    threshold (326 itemsets, 92 rules). Each returned pair and each
    one-to-one association rule must match the saved FP-Growth output.

    Hadoop Streaming emits confidence/lift to 6 decimal places, so metrics
    are compared with a 1e-6 *absolute* tolerance; support counts must be
    exactly identical.
    """
    if type(n_baskets) is not int or n_baskets <= 0:
        raise ValueError("n_baskets must be a positive integer")
    if not 0 <= min_confidence <= 1:
        raise ValueError("min_confidence must be in [0, 1]")

    singleton_counts = {}
    fpg_pairs = {}
    for row in fpg_itemset_records:
        items = tuple(sorted(int(x) for x in row["items"]))
        count = int(row["freq"])
        if len(items) == 1:
            if items[0] in singleton_counts:
                raise ValueError("Duplicate FP-Growth singleton")
            singleton_counts[items[0]] = count
        elif len(items) == 2:
            if items in fpg_pairs:
                raise ValueError("Duplicate FP-Growth frequent pair")
            fpg_pairs[items] = count

    mr_pairs = {}
    exact_rule_keys = set()
    for row in mr_records:
        a, b = int(row["item_a"]), int(row["item_b"])
        if a == b:
            raise ValueError("Invalid Hadoop pair with identical products")
        key = tuple(sorted((a, b)))
        if key in mr_pairs:
            raise ValueError("Duplicate Hadoop pair")
        count = int(row["pair_count"])
        mr_pairs[key] = count
        if a not in singleton_counts or b not in singleton_counts:
            raise ValueError(f"Missing FP-Growth singleton frequency for {key}")

        count_a, count_b = singleton_counts[a], singleton_counts[b]
        expected_values = {
            "support": count / n_baskets,
            "conf_a_to_b": count / count_a,
            "conf_b_to_a": count / count_b,
            "lift": count * n_baskets / (count_a * count_b),
        }
        for field, expected in expected_values.items():
            observed = float(row[field])
            if not math.isclose(observed, expected, rel_tol=0, abs_tol=1e-6):
                raise ValueError(
                    f"Incorrect Hadoop {field} for pair {key}: "
                    f"observed={observed}, expected={expected}"
                )

        # Use exact integer count ratios, never rounded Hadoop CSV metrics,
        # when determining whether a rule meets the confidence threshold.
        if count / count_a >= min_confidence:
            exact_rule_keys.add((a, b))
        if count / count_b >= min_confidence:
            exact_rule_keys.add((b, a))

    missing = sorted(set(fpg_pairs) - set(mr_pairs))
    extra = sorted(set(mr_pairs) - set(fpg_pairs))
    different_counts = sorted(
        key for key in set(mr_pairs) & set(fpg_pairs)
        if mr_pairs[key] != fpg_pairs[key]
    )
    if missing or extra or different_counts:
        raise ValueError(
            "Hadoop/FP-Growth frequent-pair mismatch: "
            f"missing={missing[:5]}, extra={extra[:5]}, "
            f"different_counts={different_counts[:5]}"
        )

    fpg_rule_keys = set()
    for row in fpg_rule_records:
        ant, cons = row["antecedent"], row["consequent"]
        if len(ant) == 1 and len(cons) == 1:
            key = (int(ant[0]), int(cons[0]))
            if key in fpg_rule_keys:
                raise ValueError("Duplicate FP-Growth association rule")
            fpg_rule_keys.add(key)

    if exact_rule_keys != fpg_rule_keys:
        raise ValueError(
            "Hadoop/FP-Growth directional rule mismatch: "
            f"missing={sorted(fpg_rule_keys - exact_rule_keys)[:5]}, "
            f"extra={sorted(exact_rule_keys - fpg_rule_keys)[:5]}"
        )

    count = len(fpg_pairs)
    return {
        "training_baskets": n_baskets,
        "mapreduce_frequent_pairs": len(mr_pairs),
        "fpgrowth_frequent_pairs": count,
        "shared_frequent_pairs": count,
        "pair_jaccard": 1.0,
        "pair_count_mismatches": 0,
        "mapreduce_one_to_one_rules": len(exact_rule_keys),
        "fpgrowth_one_to_one_rules": len(fpg_rule_keys),
        "rule_sets_identical": True,
        "counts_and_metrics_verified": True,
    }


def compare_saved_fpgrowth(
    spark, config=None, export_metadata=None,
    hadoop_run_metadata=None, fpgrowth_fit_seconds=None
):
    """Compare the FULL-DATA baseline to Module 3's saved final model.

    Do not benchmark a sampled 10% dry run against a 100% FP-Growth fit.
    The optional FP-Growth fit runtime must be measured independently on
    the same source and Spark/YARN machine; the saved Module 3 pipeline's
    elapsed time also includes evaluation and saving, so it is NOT a fair
    mining-only time.
    """
    cfg = config or MapReduceConfig()
    if cfg.sample_fraction != 1.0:
        raise ValueError("Cannot compare a sampled Hadoop run to full-data FP-Growth")
    if cfg.min_support != MIN_SUPPORT or cfg.min_confidence != MIN_CONF:
        raise ValueError("Support/confidence thresholds differ from saved final model")
    if not export_metadata or not hadoop_run_metadata:
        raise ValueError("Full export and Hadoop run metadata are required")
    if (hadoop_run_metadata.get("baskets") != export_metadata.get("baskets")
            or hadoop_run_metadata.get("input_path") != cfg.input_path):
        raise ValueError("Hadoop run metadata does not match the training export")

    model_metrics = json.loads(
        spark.read.text(cfg.model_root + "/metrics").first()["value"]
    )
    expected_train = int(model_metrics["training_baskets"])
    if int(export_metadata["baskets"]) != expected_train:
        raise ValueError(
            "Hadoop export basket count differs from FP-Growth training count: "
            f"{export_metadata['baskets']} vs {expected_train}"
        )

    fpg_itemsets = spark.read.parquet(
        cfg.model_root + "/frequent_itemsets"
    ).filter(F.size("items").isin(1, 2)).collect()
    fpg_rules = spark.read.parquet(
        cfg.model_root + "/association_rules"
    ).filter(
        (F.size("antecedent") == 1) & (F.size("consequent") == 1)
    ).collect()
    mr_records = load_pair_results(spark, cfg).collect()

    result = compare_pair_records(
        mr_records, fpg_itemsets, fpg_rules,
        expected_train, cfg.min_confidence
    )
    result["hadoop_two_stage_mining_seconds"] = float(
        hadoop_run_metadata["total_mining_seconds"]
    )
    result["fpgrowth_fit_seconds"] = (
        float(fpgrowth_fit_seconds)
        if fpgrowth_fit_seconds is not None else None
    )
    result["runtime_note"] = (
        "Hadoop runtime measures only its two YARN MapReduce stages, "
        "excluding Spark Parquet-to-text export. FP-Growth model fitting "
        "and fit-plus-materialization are separate measurements: "
        "materialization includes counting frequent itemsets and rules. "
        "The algorithms mine different itemset sizes, so these timings "
        "must not be represented as a like-for-like performance ranking."
    )
    return result


def finalize_benchmark_record(
    comparison, fpgrowth_fit_seconds,
    fpgrowth_fit_plus_materialization_seconds
):
    """Add both measured Spark timings without altering verified comparison.

    The two Spark durations are cumulative: the second includes fitting
    and materializing both freqItemsets and associationRules. The Hadoop
    measurement covers its two streaming mining jobs, not input export.
    """
    if not comparison.get("counts_and_metrics_verified") or not comparison.get("rule_sets_identical"):
        raise ValueError("Benchmark comparison must pass parity checks before saving")
    fit = float(fpgrowth_fit_seconds)
    cumulative = float(fpgrowth_fit_plus_materialization_seconds)
    if not math.isfinite(fit) or not math.isfinite(cumulative) or fit < 0 or cumulative < fit:
        raise ValueError("Invalid FP-Growth timings: cumulative must be >= fitting time")
    result = dict(comparison)
    result["fpgrowth_fit_seconds"] = fit
    result["fpgrowth_fit_plus_materialization_seconds"] = cumulative
    result["fpgrowth_materialization_extra_seconds"] = cumulative - fit
    result["measurement_scope"] = {
        "hadoop_two_stage_mining_seconds": (
            "Stage 1 and Stage 2 Hadoop Streaming wall-clock runtime only; "
            "excludes exporting baskets from Spark to HDFS text"
        ),
        "fpgrowth_fit_seconds": (
            "Time spent in train_fpgrowth estimator fit"
        ),
        "fpgrowth_fit_plus_materialization_seconds": (
            "Cumulative fit time plus sequential freqItemsets.count() and "
            "associationRules.count() actions"
        ),
    }
    return result


def save_benchmark_record(spark, record, config=None):
    """Persist one JSON benchmark record under Module 4's own HDFS output.

    Does not overwrite ETL products/baskets, the FP-Growth model, or the
    separate raw Hadoop stage outputs. Returns the exact HDFS URI written.
    """
    cfg = config or MapReduceConfig()
    if not record.get("counts_and_metrics_verified") or not record.get("rule_sets_identical"):
        raise ValueError("Cannot persist an unverified benchmark")
    if record.get("fpgrowth_fit_plus_materialization_seconds") is None:
        raise ValueError("Record must include both FP-Growth timing measurements")
    if cfg.sample_fraction != 1.0:
        raise ValueError("Final benchmark must use the full training split")
    dest = cfg.hdfs_uri + cfg.output_root + "/benchmark_metrics"
    payload = json.dumps(record, sort_keys=True, allow_nan=False)
    spark.createDataFrame([(payload,)], ["value"]).coalesce(1).write.mode(
        "overwrite"
    ).text(dest)
    return dest


def load_benchmark_record(spark, config=None):
    """Reload the persisted benchmark as a Python dictionary."""
    cfg = config or MapReduceConfig()
    path = cfg.hdfs_uri + cfg.output_root + "/benchmark_metrics"
    return json.loads(spark.read.text(path).first()["value"])
