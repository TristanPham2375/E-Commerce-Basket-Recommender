"""Module 4: two-stage Hadoop Streaming Apriori-style frequent-pair baseline.

Adapted from the team's original MapReduce implementation. The four mapper/
reducer programs remain in modules/mapreduce_streaming/ and are shipped to YARN
with Hadoop Streaming's -files argument.

IMPORTING THIS MODULE DOES NOT start Spark, mutate HDFS, create local files,
or stop any Spark session. Call the stages explicitly from the master notebook.
"""

from dataclasses import dataclass
import glob
import math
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
        if (not self.output_root.startswith("/cp422/output/")
                or self.output_root.rstrip("/") == "/cp422/output"):
            raise ValueError("output_root must be within /cp422/output/")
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
        _run_command(["hdfs", "dfs", "-rm", "-r", "-f", output])

    cmd_prefix = ["hadoop", "jar", jar]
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
        "hdfs", "dfs", "-getmerge", cfg.stage1_path, "item_counts.tsv"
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
