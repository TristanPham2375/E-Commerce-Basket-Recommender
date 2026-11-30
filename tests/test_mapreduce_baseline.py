# Unit and regression tests for Module 4's Hadoop Streaming mapper/reducer scripts.
"""Verify the versioned Hadoop Streaming scripts without requiring Hadoop.

These tests run the exact mapper/reducer .py files shipped through Hadoop's
-files option. A Python sort simulates the shuffle/sort stage.
"""

import math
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
    assert "fpgrowth_support_005_conf_010" in text
    assert 'F.col("split") == "train"' in text            # trains on prior baskets only
    assert "math.ceil(MIN_SUPPORT * N_BASKETS)" in text    # same rule Spark FP-Growth uses
    assert math.ceil(0.005 * 3_214_874) == 16_075          # README's training-basket count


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
