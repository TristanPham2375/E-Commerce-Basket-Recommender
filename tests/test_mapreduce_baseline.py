# Unit and regression tests for Module 4's Hadoop Streaming mapper/reducer scripts.
"""Verify the versioned Hadoop Streaming scripts without requiring Hadoop.

These tests run the exact mapper/reducer .py files shipped through Hadoop's
-files option. A Python sort simulates the shuffle/sort stage.
"""

import math
import importlib
import random
import re
import shutil
import subprocess
import sys
from collections import Counter
from itertools import combinations
from pathlib import Path

import pytest

MODULE_FILE = Path(__file__).resolve().parents[1] / "modules" / "member4_mapreduce_module.py"
sys.path.insert(0, str(MODULE_FILE.parent))
import member4_mapreduce_module as mr
SCRIPT_SOURCE = MODULE_FILE.parent / "mapreduce_streaming"
SCRIPT_NAMES = ("mapper1.py", "sum_reducer.py", "mapper2.py", "pair_reducer.py")


@pytest.fixture(scope="module")
def work(tmp_path_factory):
    """Copy real repository scripts into an isolated local test workdir."""
    directory = tmp_path_factory.mktemp("mr")
    for name in SCRIPT_NAMES:
        source = SCRIPT_SOURCE / name
        assert source.is_file(), f"Missing checked-in Hadoop script: {source}"
        shutil.copyfile(source, directory / name)
    return directory


def run(work, script, stdin="", args=()):
    result = subprocess.run(
        [sys.executable, script, *map(str, args)],
        input=stdin, capture_output=True, text=True, cwd=work, check=True,
    )
    return result.stdout


def shuffle_sort(text):
    """Stand-in for Hadoop's shuffle/sort: group identical keys together."""
    return "".join(sorted(line + "\n" for line in text.splitlines() if line))


def lines(text):
    return [line for line in text.splitlines() if line]


def run_pipeline(work, baskets, min_count):
    """Full Stage 1 -> Stage 2 pipeline on 'order_id<TAB>item,item' lines."""
    data = "".join(f"{i}\t{','.join(items)}\n" for i, items in enumerate(baskets, 1))
    s1 = run(work, "mapper1.py", data)
    s1 = run(work, "sum_reducer.py", shuffle_sort(s1), [0])            # combiner
    s1 = run(work, "sum_reducer.py", shuffle_sort(s1), [min_count])    # reducer
    (work / "item_counts.tsv").write_text(s1)
    s2 = run(work, "mapper2.py", data)
    s2 = run(work, "sum_reducer.py", shuffle_sort(s2), [0])            # combiner
    s2 = run(work, "pair_reducer.py", shuffle_sort(s2), [min_count])
    return s1, s2


# ---------------------------------------------------------------- Stage 1 mapper
def test_mapper1_emits_each_distinct_item_once_and_a_basket_marker(work):
    out = lines(run(work, "mapper1.py", "1\ta,b,a,c\n"))
    assert sorted(out) == sorted(["__BASKETS__\t1", "a\t1", "b\t1", "c\t1"])


def test_mapper1_skips_blank_and_malformed_lines(work):
    out = run(work, "mapper1.py", "\n\nnotabs\n7\t\n")
    assert out == ""


# ------------------------------------------------------------- sum reducer/combiner
def test_sum_reducer_sums_per_key_and_applies_threshold(work):
    data = shuffle_sort("a\t1\na\t1\na\t1\nb\t1\nb\t1\nc\t1\n")
    assert lines(run(work, "sum_reducer.py", data, [2])) == ["a\t3", "b\t2"]


def test_sum_reducer_always_keeps_basket_total(work):
    data = shuffle_sort("__BASKETS__\t1\n__BASKETS__\t1\nx\t1\n")
    assert lines(run(work, "sum_reducer.py", data, [100])) == ["__BASKETS__\t2"]


def test_combiner_partial_sums_do_not_change_final_result(work):
    raw = "a\t1\na\t1\nb\t1\na\t1\nb\t1\n"
    direct = run(work, "sum_reducer.py", shuffle_sort(raw), [2])
    # combiner runs on two map outputs separately, reducer then merges the partials
    part1 = run(work, "sum_reducer.py", shuffle_sort("a\t1\na\t1\nb\t1\n"), [0])
    part2 = run(work, "sum_reducer.py", shuffle_sort("a\t1\nb\t1\n"), [0])
    merged = run(work, "sum_reducer.py", shuffle_sort(part1 + part2), [2])
    assert lines(direct) == lines(merged) == ["a\t3", "b\t2"]


# ---------------------------------------------------------------- Stage 2 mapper
def test_mapper2_pairs_only_frequent_items_in_sorted_order(work):
    (work / "item_counts.tsv").write_text("__BASKETS__\t3\na\t3\nb\t3\nc\t3\n")
    out = lines(run(work, "mapper2.py", "1\tc,a,zzz,b\n"))   # zzz is infrequent -> pruned
    assert sorted(out) == ["a,b\t1", "a,c\t1", "b,c\t1"]


def test_mapper2_single_frequent_item_emits_no_pairs(work):
    (work / "item_counts.tsv").write_text("__BASKETS__\t3\na\t3\nb\t3\n")
    assert run(work, "mapper2.py", "1\ta,zzz\n") == ""


# ---------------------------------------------------------------- Stage 2 reducer
def test_pair_reducer_computes_support_confidence_and_lift(work):
    # N=6, count(a)=count(b)=4, count(a,b)=3 -> support .5, conf .75, lift 3*6/(4*4)=1.125
    (work / "item_counts.tsv").write_text("__BASKETS__\t6\na\t4\nb\t4\n")
    out = lines(run(work, "pair_reducer.py", "a,b\t3\n", [3]))
    assert out == ["a\tb\t3\t0.500000\t0.750000\t0.750000\t1.125000"]


def test_pair_reducer_drops_pairs_below_threshold(work):
    (work / "item_counts.tsv").write_text("__BASKETS__\t6\na\t4\nb\t4\n")
    assert run(work, "pair_reducer.py", "a,b\t2\n", [3]) == ""


# ------------------------------------------------------- end-to-end correctness
def test_pipeline_matches_brute_force_counts_and_metrics(work):
    rng = random.Random(7)
    baskets = [
        [str(rng.randint(1, 12)) for _ in range(rng.randint(1, 8))]   # includes duplicates
        for _ in range(300)
    ]
    min_count = 30
    s1, s2 = run_pipeline(work, baskets, min_count)

    distinct = [set(b) for b in baskets]
    n = len(distinct)
    item_counts = Counter(i for b in distinct for i in b)
    frequent = {i for i, c in item_counts.items() if c >= min_count}
    pair_counts = Counter(
        pair for b in distinct for pair in combinations(sorted(b & frequent), 2)
    )
    expected = {p: c for p, c in pair_counts.items() if c >= min_count}
    assert expected, "test data must contain at least one frequent pair"

    got_items = dict(line.split("\t") for line in lines(s1))
    assert int(got_items.pop("__BASKETS__")) == n
    assert {k: int(v) for k, v in got_items.items()} == {i: item_counts[i] for i in frequent}

    got = {}
    for line in lines(s2):
        a, b, count, support, conf_ab, conf_ba, lift = line.split("\t")
        got[(a, b)] = (int(count), float(support), float(conf_ab), float(conf_ba), float(lift))
    assert set(got) == set(expected)
    for (a, b), c in expected.items():
        count, support, conf_ab, conf_ba, lift = got[(a, b)]
        assert count == c
        assert support == pytest.approx(c / n, abs=1e-6)
        assert conf_ab == pytest.approx(c / item_counts[a], abs=1e-6)
        assert conf_ba == pytest.approx(c / item_counts[b], abs=1e-6)
        assert lift == pytest.approx(c * n / (item_counts[a] * item_counts[b]), abs=1e-5)


# ----------------------------------------- configuration consistency with Module 3
def test_module_config_matches_saved_fpgrowth_model():
    text = MODULE_FILE.read_text()
    assert re.search(r"^MIN_SUPPORT\s*=\s*0\.005\b", text, re.MULTILINE)
    assert re.search(r"^MIN_CONF\s*=\s*0\.10\b", text, re.MULTILINE)
    assert re.search(r"^SAMPLE_FRACTION\s*=\s*1\.0\b", text, re.MULTILINE)
    assert "fpgrowth_support_005_conf_010" in text
    assert 'F.col("split") == "train"' in text
    assert "math.ceil(cfg.min_support * n_baskets)" in text
    assert math.ceil(0.005 * 3_214_874) == 16_075


def test_hadoop_streaming_scripts_are_standalone_and_versioned():
    assert {p.name for p in SCRIPT_SOURCE.glob("*.py")} == set(SCRIPT_NAMES)
    for name in SCRIPT_NAMES:
        content = (SCRIPT_SOURCE / name).read_text()
        assert content.startswith("#!/usr/bin/env python3")
        assert "import sys" in content
    # The runner must source these files rather than embedding duplicate code.
    runner = MODULE_FILE.read_text()
    assert 'STREAMING_SOURCE_DIR = Path(__file__).resolve().parent / "mapreduce_streaming"' in runner
    assert ".write_text(r'''" not in runner


def test_importing_runner_is_safe_and_does_not_start_spark():
    """The runner must not launch Hadoop/Spark jobs when merely imported."""
    snippet = (
        "import sys; sys.path.insert(0, " + repr(str(MODULE_FILE.parent)) + "); "
        "import member4_mapreduce_module as mr; "
        "print(mr.MapReduceConfig().sample_fraction)"
    )
    result = subprocess.run(
        [sys.executable, "-c", snippet], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip() == "1.0"
    assert not any(x in result.stdout for x in ("Spark", "Hadoop", "Scripts written"))


def test_config_rejects_unsafe_paths_and_bad_inputs():
    with pytest.raises(ValueError, match="output_root"):
        mr.MapReduceConfig(output_root="/cp422/raw")
    with pytest.raises(ValueError, match="output_root"):
        mr.MapReduceConfig(output_root="/cp422/output")
    with pytest.raises(ValueError, match="sample_fraction"):
        mr.MapReduceConfig(sample_fraction=0)
    with pytest.raises(ValueError, match="num_reducers"):
        mr.MapReduceConfig(num_reducers=0)
    with pytest.raises(ValueError, match="min_support"):
        mr.MapReduceConfig(min_support=1.5)


def test_runner_rejects_mismatched_export_without_running_commands(monkeypatch):
    def unexpected(*args, **kwargs):
        raise AssertionError("Hadoop command should not be invoked")
    monkeypatch.setattr(mr, "_run_command", unexpected)
    cfg = mr.MapReduceConfig()
    with pytest.raises(ValueError, match="support threshold"):
        mr.run_hadoop_streaming(
            {"baskets": 100, "min_count": 99,
             "sample_fraction": 1.0, "input_path": cfg.input_path}, cfg
        )


def test_runner_builds_two_real_hadoop_commands(monkeypatch, tmp_path):
    """Validate the streaming command wiring without requiring a live YARN job."""
    cfg = mr.MapReduceConfig(work_dir=str(tmp_path))
    commands = []

    def mock_command(command, cwd=None):
        commands.append(list(command))
        if "-getmerge" in command:
            (tmp_path / "item_counts.tsv").write_text(
                "__BASKETS__\t100\n1\t20\n2\t10\n"
            )
        return 1.25, ""

    monkeypatch.setattr(mr, "_run_command", mock_command)
    monkeypatch.setattr(mr, "_streaming_jar", lambda: "/opt/hadoop/hadoop-streaming.jar")
    monkeypatch.setattr(mr, "_hadoop_bin", lambda name: f"/opt/test-hadoop/bin/{name}")
    metadata = {
        "baskets": 100, "min_count": 1,
        "sample_fraction": 1.0, "input_path": cfg.input_path
    }

    result = mr.run_hadoop_streaming(metadata, config=cfg)
    hadoop_jobs = [cmd for cmd in commands if cmd[:2] == ["/opt/test-hadoop/bin/hadoop", "jar"]]
    assert any(cmd[0] == "/opt/test-hadoop/bin/hdfs" for cmd in commands)
    assert len(hadoop_jobs) == 2
    assert "mapper1.py,sum_reducer.py" in hadoop_jobs[0]
    assert "mapper2.py,sum_reducer.py,pair_reducer.py,item_counts.tsv" in hadoop_jobs[1]
    assert result["frequent_items"] == 2
    assert result["total_mining_seconds"] == pytest.approx(2.5)
    assert result["stage1_path"] == "/cp422/output/mapreduce/stage1_items"
    assert result["stage2_path"] == "/cp422/output/mapreduce/stage2_pairs"
    assert (tmp_path / "mapper1.py").is_file()
    assert (tmp_path / "pair_reducer.py").is_file()


def test_runner_rejects_wrong_hadoop_basket_count(monkeypatch, tmp_path):
    cfg = mr.MapReduceConfig(work_dir=str(tmp_path))
    def mock_command(command, cwd=None):
        if "-getmerge" in command:
            (tmp_path / "item_counts.tsv").write_text(
                "__BASKETS__\t99\n1\t20\n"
            )
        return 0.1, ""
    monkeypatch.setattr(mr, "_run_command", mock_command)
    monkeypatch.setattr(mr, "_streaming_jar", lambda: "streaming.jar")
    monkeypatch.setattr(mr, "_hadoop_bin", lambda name: f"/opt/test-hadoop/bin/{name}")
    metadata = {
        "baskets": 100, "min_count": 1,
        "sample_fraction": 1.0, "input_path": cfg.input_path
    }
    with pytest.raises(ValueError, match="basket count"):
        mr.run_hadoop_streaming(metadata, config=cfg)


# --------------------------------------------------------- FP-Growth benchmark parity
@pytest.fixture
def matching_pair_records():
    # Six baskets: singleton counts = 4/4, frequent pair count = 3.
    # Support = 0.5, confidence = 0.75 both ways, lift = 1.125.
    mr_rows = [{
        "item_a": "1", "item_b": "2", "pair_count": 3,
        "support": 0.5, "conf_a_to_b": 0.75,
        "conf_b_to_a": 0.75, "lift": 1.125,
    }]
    itemsets = [
        {"items": [1], "freq": 4},
        {"items": [2], "freq": 4},
        {"items": [1, 2], "freq": 3},
    ]
    rules = [
        {"antecedent": [1], "consequent": [2]},
        {"antecedent": [2], "consequent": [1]},
    ]
    return mr_rows, itemsets, rules


def test_exact_pair_parity_with_fpgrowth(matching_pair_records):
    rows, itemsets, rules = matching_pair_records
    result = mr.compare_pair_records(rows, itemsets, rules, 6)
    assert result["mapreduce_frequent_pairs"] == 1
    assert result["fpgrowth_frequent_pairs"] == 1
    assert result["shared_frequent_pairs"] == 1
    assert result["pair_jaccard"] == 1.0
    assert result["mapreduce_one_to_one_rules"] == 2
    assert result["rule_sets_identical"] is True
    assert result["counts_and_metrics_verified"] is True


def test_pair_parity_rejects_wrong_counts(matching_pair_records):
    rows, itemsets, rules = matching_pair_records
    rows[0]["pair_count"] = 2
    with pytest.raises(ValueError, match="Incorrect Hadoop"):
        mr.compare_pair_records(rows, itemsets, rules, 6)


def test_pair_parity_rejects_missing_frequent_pairs(matching_pair_records):
    rows, itemsets, rules = matching_pair_records
    itemsets.append({"items": [3], "freq": 4})
    itemsets.append({"items": [1, 3], "freq": 3})
    with pytest.raises(ValueError, match="frequent-pair mismatch"):
        mr.compare_pair_records(rows, itemsets, rules, 6)


def test_pair_parity_rejects_inaccurate_lift(matching_pair_records):
    rows, itemsets, rules = matching_pair_records
    rows[0]["lift"] = 5.0
    with pytest.raises(ValueError, match="Incorrect Hadoop lift"):
        mr.compare_pair_records(rows, itemsets, rules, 6)


def test_pair_parity_rejects_missing_directional_rule(matching_pair_records):
    rows, itemsets, rules = matching_pair_records
    with pytest.raises(ValueError, match="directional rule mismatch"):
        mr.compare_pair_records(rows, itemsets, rules[:1], 6)


def test_full_data_compare_rejects_sampled_dry_run():
    cfg = mr.MapReduceConfig(sample_fraction=0.1)
    with pytest.raises(ValueError, match="sampled Hadoop run"):
        mr.compare_saved_fpgrowth(None, cfg)


def test_config_rejects_parent_path_traversal():
    for path in ("/cp422/output/../raw", "/cp422/output/jobs/../../raw"):
        with pytest.raises(ValueError, match="output_root"):
            mr.MapReduceConfig(output_root=path)



def test_hadoop_binary_resolves_HADOOP_HOME_without_path(monkeypatch, tmp_path):
    home = tmp_path / "hadoop"
    (home / "bin").mkdir(parents=True)
    for name in ("hadoop", "hdfs"):
        (home / "bin" / name).write_text("#!/bin/sh\\n")
    monkeypatch.setenv("HADOOP_HOME", str(home))
    monkeypatch.setenv("PATH", str(tmp_path))
    assert mr._hadoop_bin("hadoop") == str(home / "bin" / "hadoop")
    assert mr._hadoop_bin("hdfs") == str(home / "bin" / "hdfs")
    with pytest.raises(ValueError, match="Unsupported"):
        mr._hadoop_bin("yarn")


# --------------------------------------------- persisted, scoped benchmarking
def test_finalize_benchmark_record_preserves_source_and_measured_scopes():
    source = {
        "training_baskets": 3_214_874,
        "counts_and_metrics_verified": True,
        "rule_sets_identical": True,
        "hadoop_two_stage_mining_seconds": 67.26,
        "fpgrowth_fit_seconds": None,
    }
    result = mr.finalize_benchmark_record(source, 16.3, 307.97)
    assert source["fpgrowth_fit_seconds"] is None
    assert result["fpgrowth_fit_seconds"] == pytest.approx(16.3)
    assert result["fpgrowth_fit_plus_materialization_seconds"] == pytest.approx(307.97)
    assert result["fpgrowth_materialization_extra_seconds"] == pytest.approx(291.67)
    assert result["hadoop_two_stage_mining_seconds"] == pytest.approx(67.26)
    assert "freqItemsets.count()" in result["measurement_scope"]["fpgrowth_fit_plus_materialization_seconds"]


def test_finalize_benchmark_rejects_unverified_or_invalid_measurements():
    with pytest.raises(ValueError, match="parity"):
        mr.finalize_benchmark_record(
            {"counts_and_metrics_verified": False, "rule_sets_identical": True},
            1.0, 2.0
        )
    verified = {"counts_and_metrics_verified": True, "rule_sets_identical": True}
    for fitting, cumulative in ((-1, 2), (3, 2), (float("nan"), 4), (2, float("inf"))):
        with pytest.raises(ValueError, match="Invalid FP-Growth timings"):
            mr.finalize_benchmark_record(verified, fitting, cumulative)


def test_save_benchmark_record_uses_dedicated_hdfs_root():
    class FakeWriter:
        def __init__(self):
            self.path = None
        def mode(self, value):
            assert value == "overwrite"
            return self
        def text(self, path):
            self.path = path

    class FakeFrame:
        def __init__(self):
            self.write = FakeWriter()
        def coalesce(self, n):
            assert n == 1
            return self

    class FakeSpark:
        def __init__(self):
            self.frame = None
        def createDataFrame(self, rows, cols):
            import json
            assert cols == ["value"]
            parsed = json.loads(rows[0][0])
            assert parsed["fpgrowth_fit_seconds"] == 16.3
            self.frame = FakeFrame()
            return self.frame

    spark = FakeSpark()
    verified = mr.finalize_benchmark_record(
        {"counts_and_metrics_verified": True, "rule_sets_identical": True,
         "hadoop_two_stage_mining_seconds": 67.26}, 16.3, 307.97
    )
    path = mr.save_benchmark_record(
        spark, verified, mr.MapReduceConfig(output_root="/cp422/output/mapreduce/full")
    )
    assert path == "hdfs://spark-master:9000/cp422/output/mapreduce/full/benchmark_metrics"
    assert spark.frame.write.path == path
    with pytest.raises(ValueError, match="full training"):
        mr.save_benchmark_record(spark, verified, mr.MapReduceConfig(sample_fraction=0.01))


def test_integrated_notebook_module4_cells_compile_and_keep_outputs_empty():
    """Guard the single master notebook against missing Module 4 wiring."""
    import json
    notebook = (
        MODULE_FILE.parent.parent / "notebook" / "CP422_MarketBasket.ipynb"
    )
    nb = json.loads(notebook.read_text())
    assert nb["nbformat"] == 4
    ids = [cell["id"] for cell in nb["cells"]]
    assert len(ids) == len(set(ids))

    source = "\n".join("".join(cell["source"]) for cell in nb["cells"])
    for required in (
        "RUN_M4_HADOOP = True",
        "MapReduceConfig(",
        "prepare_training_input(spark, m4_cfg)",
        "run_hadoop_streaming(m4_export, m4_cfg)",
        "compare_saved_fpgrowth(",
        "finalize_benchmark_record(",
        "save_benchmark_record(",
        "load_benchmark_record(",
        "from fpgrowth import train_fpgrowth",
    ):
        assert required in source

    for cell in nb["cells"]:
        if cell["cell_type"] == "code":
            assert cell["execution_count"] is None
            assert cell["outputs"] == []
            compile("".join(cell["source"]), str(notebook), "exec")
