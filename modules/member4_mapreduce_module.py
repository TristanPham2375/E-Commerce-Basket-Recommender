# =====================================================================
# Member 4 - Hadoop MapReduce Apriori-style Baseline & Benchmarking
# Each "# %%" block is one notebook cell. Paste them in order into the
# "Hadoop MapReduce Apriori Baseline" section of the master notebook.
# =====================================================================

# %% [markdown]
# ## 7. Hadoop MapReduce Apriori Baseline
# Two-stage Hadoop Streaming pipeline (Python mapper/reducer):
# - **Stage 1:** count single items (support counts) + total basket count N
# - **Stage 2:** count frequent item *pairs* (only items that passed Stage 1,
#   the Apriori pruning step) and compute support, confidence, lift.

# %%
# ==================================
# MapReduce Config
# ==================================
import os, math, time, subprocess, glob
from pathlib import Path
from pyspark.sql import SparkSession
try:
    spark
except NameError:   # running outside the master notebook
    spark = SparkSession.builder.appName("cp422-mr-baseline").getOrCreate()

MIN_SUPPORT      = 0.005     # identical to the saved FP-Growth model (0.5% support)
MIN_CONF         = 0.10      # identical to the saved FP-Growth model (10% confidence)
SAMPLE_FRACTION  = 0.1       # 0.1 = quick dry run (counts will NOT match FP-Growth); change to 1.0 for the real run
NUM_REDUCERS     = 2

HDFS             = "hdfs://spark-master:9000"
BASKETS_PARQUET  = HDFS + "/cp422/processed/etl/baskets"                         # Module 2 output, partitioned by split
MODEL_ROOT       = HDFS + "/cp422/models/fpgrowth_support_005_conf_010"          # Module 3 saved artifacts
MR_INPUT         = "/cp422/processed/baskets_txt"
MR_STAGE1_OUT    = "/cp422/output/mr_stage1_items"
MR_STAGE2_OUT    = "/cp422/output/mr_stage2_pairs"

SCRIPT_DIR = Path(os.environ.get("MR_SCRIPT_DIR", "/home/myuser/mr_scripts"))
SCRIPT_DIR.mkdir(parents=True, exist_ok=True)


def sh(cmd, cwd=None, check=True):
    """Run a shell command, print its tail, return (seconds, stdout+stderr)."""
    t0 = time.time()
    r = subprocess.run(cmd, shell=True, cwd=cwd, capture_output=True, text=True, executable="/bin/bash")
    out = (r.stdout or "") + (r.stderr or "")
    dt = time.time() - t0
    if check and r.returncode != 0:
        print(out[-3000:])
        raise RuntimeError(f"Command failed ({r.returncode}): {cmd[:120]}")
    return dt, out

# %%
# ==================================
# Write mapper / reducer scripts
# ==================================
(SCRIPT_DIR / "mapper1.py").write_text(r'''#!/usr/bin/env python3
# Stage 1 mapper: input line = order_id <TAB> item,item,item
# emits (item, 1) for each distinct item, plus (__BASKETS__, 1) per basket
import sys
for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) < 2 or not parts[1]:
        continue
    print("__BASKETS__\t1")
    for item in set(parts[1].split(",")):
        print(item + "\t1")
''')

(SCRIPT_DIR / "sum_reducer.py").write_text(r'''#!/usr/bin/env python3
# Sums values per key. argv[1] = min count (0 = no filtering, used as combiner).
# The special key __BASKETS__ is always kept.
import sys
min_count = int(sys.argv[1]) if len(sys.argv) > 1 else 0
cur, total = None, 0
def flush():
    if cur is not None and (cur == "__BASKETS__" or total >= min_count):
        print(cur + "\t" + str(total))
for line in sys.stdin:
    k, v = line.rstrip("\n").split("\t")
    if k != cur:
        flush()
        cur, total = k, 0
    total += int(v)
flush()
''')

(SCRIPT_DIR / "mapper2.py").write_text(r'''#!/usr/bin/env python3
# Stage 2 mapper: keep only frequent items (from Stage 1), emit each item pair
import sys
from itertools import combinations
freq = set()
with open("item_counts.tsv") as f:
    for l in f:
        k, v = l.rstrip("\n").split("\t")
        if k != "__BASKETS__":
            freq.add(k)
for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) < 2 or not parts[1]:
        continue
    items = sorted(set(parts[1].split(",")) & freq)
    for a, b in combinations(items, 2):
        print(a + "," + b + "\t1")
''')

(SCRIPT_DIR / "pair_reducer.py").write_text(r'''#!/usr/bin/env python3
# Stage 2 reducer: sum pair counts, keep >= min count, compute rule metrics.
# argv[1] = min pair count. Output: a b count support conf(a->b) conf(b->a) lift
import sys
min_count = int(sys.argv[1])
counts, N = {}, 0
with open("item_counts.tsv") as f:
    for l in f:
        k, v = l.rstrip("\n").split("\t")
        if k == "__BASKETS__":
            N = int(v)
        else:
            counts[k] = int(v)
def emit(key, total):
    if key is None or total < min_count:
        return
    a, b = key.split(",")
    support = total / N
    print("\t".join([a, b, str(total), "%.6f" % support,
                     "%.6f" % (total / counts[a]), "%.6f" % (total / counts[b]),
                     "%.6f" % (total * N / (counts[a] * counts[b]))]))
cur, total = None, 0
for line in sys.stdin:
    k, v = line.rstrip("\n").split("\t")
    if k != cur:
        emit(cur, total)
        cur, total = k, 0
    total += int(v)
emit(cur, total)
''')
print("Scripts written to", SCRIPT_DIR)

# %%
# ==================================
# Export baskets from Parquet -> text for Hadoop Streaming
# format: order_id <TAB> product_id,product_id,...
# ==================================
from pyspark.sql import functions as F

# Same data FP-Growth was fitted on: ONLY historical 'prior' baskets (split == 'train')
baskets = spark.read.parquet(BASKETS_PARQUET).filter(F.col("split") == "train")
if SAMPLE_FRACTION < 1.0:
    baskets = baskets.sample(False, SAMPLE_FRACTION, seed=42)

lines = baskets.select(
    F.concat_ws("\t",
                F.col("order_id").cast("string"),
                F.concat_ws(",", F.array_distinct(F.col("items")).cast("array<string>"))
    ).alias("value")
)
lines.write.mode("overwrite").text("hdfs://spark-master:9000" + MR_INPUT)
N_BASKETS = baskets.count()
MIN_COUNT = math.ceil(MIN_SUPPORT * N_BASKETS)   # same rule Spark FP-Growth uses
print(f"Baskets: {N_BASKETS:,} | minSupport={MIN_SUPPORT} -> min count {MIN_COUNT:,}")

# %%
# ==================================
# Free YARN memory: an open Spark session keeps containers reserved on the single 8 GB worker,
# which can leave the MapReduce jobs stuck in ACCEPTED state. Restarted again before loading results.
# ==================================
spark.stop()

# %%
# ==================================
# Stage 1: frequent single items
# ==================================
STREAM_JAR = glob.glob(os.environ.get("HADOOP_HOME", "/opt/hadoop") +
                       "/share/hadoop/tools/lib/hadoop-streaming-*.jar")[0]

sh(f"hdfs dfs -rm -r -f {MR_STAGE1_OUT}", check=False)
stage1_cmd = f"""hadoop jar {STREAM_JAR} \
  -D mapreduce.job.name=cp422_stage1_items \
  -D mapreduce.job.reduces={NUM_REDUCERS} \
  -files mapper1.py,sum_reducer.py \
  -mapper "python3 mapper1.py" \
  -combiner "python3 sum_reducer.py 0" \
  -reducer "python3 sum_reducer.py {MIN_COUNT}" \
  -input {MR_INPUT} -output {MR_STAGE1_OUT}"""
stage1_sec, _ = sh(stage1_cmd, cwd=SCRIPT_DIR)
print(f"Stage 1 runtime: {stage1_sec:.1f}s")

# pull Stage 1 result locally so Stage 2 can ship it to every task (distributed cache)
sh(f"rm -f item_counts.tsv .item_counts.tsv.crc && hdfs dfs -getmerge {MR_STAGE1_OUT} item_counts.tsv", cwd=SCRIPT_DIR)
print(sh("wc -l item_counts.tsv && head -5 item_counts.tsv", cwd=SCRIPT_DIR)[1])

# %%
# ==================================
# Stage 2: frequent pairs + support / confidence / lift
# ==================================
sh(f"hdfs dfs -rm -r -f {MR_STAGE2_OUT}", check=False)
stage2_cmd = f"""hadoop jar {STREAM_JAR} \
  -D mapreduce.job.name=cp422_stage2_pairs \
  -D mapreduce.job.reduces={NUM_REDUCERS} \
  -files mapper2.py,sum_reducer.py,pair_reducer.py,item_counts.tsv \
  -mapper "python3 mapper2.py" \
  -combiner "python3 sum_reducer.py 0" \
  -reducer "python3 pair_reducer.py {MIN_COUNT}" \
  -input {MR_INPUT} -output {MR_STAGE2_OUT}"""
stage2_sec, _ = sh(stage2_cmd, cwd=SCRIPT_DIR)
mr_total_sec = stage1_sec + stage2_sec
print(f"Stage 2 runtime: {stage2_sec:.1f}s | total MapReduce: {mr_total_sec:.1f}s")

# %%
# ==================================
# Load MapReduce rules into Spark / pandas
# ==================================
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("cp422-mr-benchmark").getOrCreate()
mr_pairs_df = (spark.read.option("sep", "\t")
    .schema("item_a string, item_b string, pair_count long, support double, "
            "conf_a_to_b double, conf_b_to_a double, lift double")
    .csv("hdfs://spark-master:9000" + MR_STAGE2_OUT))

mr_pairs = mr_pairs_df.toPandas().sort_values("lift", ascending=False)
print("Frequent pairs found by MapReduce:", len(mr_pairs))
mr_pairs.head(10)

# %%
# ==================================
# Benchmark vs Spark FP-Growth (reads Module 3's saved artifacts from HDFS)
# ==================================
import json, sys, pandas as pd
sys.path.append("/home/myuser/myfiles/E-Commerce-Basket-Recommender")   # so `modules.fpgrowth` imports inside the container

freq_itemsets = spark.read.parquet(f"{MODEL_ROOT}/frequent_itemsets")
rules_df      = spark.read.parquet(f"{MODEL_ROOT}/association_rules")

# Fair runtime: time ONLY the FP-Growth fit (+ forcing itemsets to materialise) on the same baskets.
# The saved metrics 'elapsed_seconds' also includes validation + saving, so it is not comparable.
TIME_FPG_FIT = True
if TIME_FPG_FIT:
    from modules.fpgrowth import train_fpgrowth      # repo root must be on sys.path (the master notebook already does this)
    _b = spark.read.parquet(BASKETS_PARQUET)
    _t0 = time.perf_counter()
    _m = train_fpgrowth(_b, MIN_SUPPORT, MIN_CONF, 4)
    _m.freqItemsets.count()
    fpg_runtime_sec = time.perf_counter() - _t0
else:
    fpg_runtime_sec = json.loads(spark.read.text(f"{MODEL_ROOT}/metrics").first()["value"])["elapsed_seconds"]
print(f"FP-Growth runtime: {fpg_runtime_sec:.1f}s")

fpg_pairs_pd = (freq_itemsets.filter(F.size("items") == 2)
                .select(F.col("items").cast("array<string>").alias("items"), "freq").toPandas())
fpg_pair_set = {frozenset(x) for x in fpg_pairs_pd["items"]}
mr_pair_set  = {frozenset((a, b)) for a, b in zip(mr_pairs["item_a"], mr_pairs["item_b"])}

overlap = fpg_pair_set & mr_pair_set
jaccard = len(overlap) / max(1, len(fpg_pair_set | mr_pair_set))

# directional rules from MapReduce (each pair gives up to two rules at minConfidence)
mr_rule_count = int((mr_pairs["conf_a_to_b"] >= MIN_CONF).sum() + (mr_pairs["conf_b_to_a"] >= MIN_CONF).sum())
fpg_pair_rules = rules_df.filter((F.size("antecedent") == 1) & (F.size("consequent") == 1)).count()

benchmark = pd.DataFrame({
    "Metric": ["Runtime (s)", "Frequent pairs", "1-to-1 rules (conf >= %.2f)" % MIN_CONF,
               "Pair overlap with FP-Growth", "Jaccard similarity of pair sets"],
    "Hadoop MapReduce": [round(mr_total_sec, 1), len(mr_pair_set), mr_rule_count, len(overlap), round(jaccard, 4)],
    "Spark FP-Growth":  [round(fpg_runtime_sec, 1), len(fpg_pair_set), fpg_pair_rules, len(overlap), round(jaccard, 4)],
})
# Correctness check: both systems count the same baskets, so shared pairs must have IDENTICAL counts.
fpg_counts = {frozenset(x): int(f) for x, f in zip(fpg_pairs_pd["items"], fpg_pairs_pd["freq"])}
mr_counts = {frozenset((a, b)): int(c) for a, b, c in zip(mr_pairs["item_a"], mr_pairs["item_b"], mr_pairs["pair_count"])}
count_mismatches = [k for k in overlap if fpg_counts[k] != mr_counts[k]]
print(f"Shared pairs: {len(overlap)} | pairs with differing counts: {len(count_mismatches)}")
benchmark

# %%
# ==================================
# Save benchmark + MapReduce rules to HDFS
# ==================================
spark.createDataFrame(benchmark.astype(str)).write.mode("overwrite").parquet(
    "hdfs://spark-master:9000/cp422/output/benchmark_mr_vs_fpg")
mr_pairs_df.write.mode("overwrite").parquet("hdfs://spark-master:9000/cp422/models/mr_pair_rules")
print("Saved.")
