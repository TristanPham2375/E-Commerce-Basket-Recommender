# Collaborative E-Commerce Market Basket Recommender System

**CP422 Programming for Big Data · Group 9 · Wilfrid Laurier University**

A distributed market-basket mining project using Instacart data, Hadoop HDFS, Hadoop YARN, Apache Spark (PySpark 3.5.8), and Jupyter.

> **Development status (29 Nov 2026):** Modules 2, 3 and 5 have 41 previously passing regression tests and successful real-data notebook verification. Module 4 passed 28 tests, executed real two-stage Hadoop Streaming jobs on 3,214,874 historical baskets, and exactly reproduced FP-Growth frequent pairs and one-to-one rules. The `integration/module4` branch now includes Module 4 in the master notebook; the newly integrated section and expanded regression suite still require verification. Reproducible Docker/bootstrap packaging and fresh-device testing remain outstanding. **This is not yet a clean-machine, one-command submission.**

## Project architecture

1. **HDFS raw data:** Six original Instacart CSV files under `hdfs://spark-master:9000/cp422/raw`.
2. **Module 2 — ETL:** `modules/etl.py` validates, joins and deduplicates raw records, writing transactions, product metadata, shopping baskets and metrics to HDFS.
3. **Module 3 — FP-Growth:** `modules/fpgrowth.py` trains on historical `prior` baskets, mines directional association rules, measures validation coverage and unranked hold-one-item-out hit rate, and saves the model plus supporting artifacts.
4. **Module 4 — MapReduce baseline:** `modules/member4_mapreduce_module.py` with four scripts in `modules/mapreduce_streaming/` executes Hadoop Streaming singleton and frequent-pair mining on YARN. It compares its pair counts and rules against the saved FP-Growth model using the same full training split. *It is not a dependency of Module 5 recommendation serving.*
5. **Module 5 — Recommendation/evaluation:** `modules/member5_recommender.py` builds on the teammate contribution. It now accepts integer-ID FP-Growth rules, ranks candidates by confidence × lift, evaluates HitRate@K / Recall@K and both cart/catalog coverage against Module 3's deterministic future-basket holdout, and produces real grocery examples. **Full-data validation and reserved evaluation have been executed successfully on Spark 3.5.8.**

The master notebook, `notebook/CP422_MarketBasket.ipynb`, now integrates Modules 1–5, including controlled stop/restart of Spark around the Hadoop Streaming baseline. The newly added Module 4 notebook section still requires a local smoke test after pulling this branch.

## Repository layout

```text
modules/etl.py                  Validated distributed data preparation
modules/fpgrowth.py             Validated FP-Growth and basic validation
modules/member5_recommender.py  Ranked serving, evaluation and sampling (tested)
modules/member4_mapreduce_module.py  MapReduce orchestration, parity and benchmark persistence
modules/mapreduce_streaming/   Checked-in Hadoop Streaming mapper/reducer scripts
notebook/CP422_MarketBasket.ipynb  Main runnable notebook (Modules 1–5)
tests/test_mapreduce_baseline.py  Module 4 mapper/reducer, orchestration, parity and notebook tests
tests/test_etl.py               Module 2 correctness tests
tests/test_fpgrowth.py          Module 3 correctness tests
tests/test_member5_recommender.py  Module 5 teammate unit tests
infrastructure/                Placeholder pending packaging of Docker setup
requirements.txt               Python 3 / Spark local test dependencies
```

The older separate Module 3 script and duplicate notebook were deleted after their functionality was consolidated into `modules/fpgrowth.py` and the master notebook. Their original commits remain available in Git history.

## Dataset and data separation

Source: [Instacart Market Basket Analysis](https://www.kaggle.com/competitions/instacart-market-basket-analysis/data).

Upload these six files to the HDFS raw directory: `aisles.csv`, `departments.csv`, `orders.csv`, `products.csv`, `order_products__prior.csv`, and `order_products__train.csv`. Do **not** commit raw datasets to GitHub.

- **Model training:** Only historical `prior` orders (`split='train'`).
- **Validation:** A deterministic, user-separated subset of labeled future Instacart `train` orders.
- **Reserved evaluation:** Remaining labeled future orders, excluded from model selection.
- **Unlabeled Instacart `test` orders:** Not used for training labels or evaluation.

Validated ETL output at `hdfs://spark-master:9000/cp422/processed/etl`:

| Partition | Basket count |
| --- | ---: |
| Train | 3,214,874 |
| Validation | 26,084 |
| Evaluation | 105,125 |
| **All** | **3,346,083** |

The verified ETL produced 33,819,106 transaction records, with no duplicate or empty baskets.

## FP-Growth experiments and saved model

On the validation hold-one-item-out protocol:

| Support | Confidence | Itemsets | Rules | Carts covered | Hit-rate@any |
| --- | --- | ---: | ---: | ---: | ---: |
| 1% | 30% | 116 | 2 | 5.23% | 0.20% |
| 0.5% | 30% | 326 | 5 | 9.14% | 0.37% |
| **0.5%** | **10%** | **326** | **92** | **55.57%** | **3.71%** |

For the selected model, 916 of 24,718 eligible future validation carts contained the hidden product among recommendations; 13,737 carts received at least one recommendation. Mean rule lift was **2.233**, with 91/92 directional rules above lift 1. These results describe association quality and **unranked hit-rate@any**, not top-K predictive accuracy.

Saved model root:

```text
hdfs://spark-master:9000/cp422/models/fpgrowth_support_005_conf_010/
  model/
  association_rules/
  frequent_itemsets/
  metrics/
```

The model was trained with **0.5% min support and 10% min confidence**. Only the tested support values have been compared; 0.5% is a practical choice, not a proven global optimum.

**Module 5 integration verification:** The saved FP-Growth `antecedent` / `consequent` arrays contain **integer** product IDs. Module 5 now normalizes rules/baskets to integers and has 16 passing synthetic tests on Spark **3.5.8**. It was also executed against the persisted real-data rule set: 24,718 eligible validation carts and 99,646 eligible held-out evaluation carts. HitRate@5 was **3.51% / 3.38%**, HitRate@10 was **3.71% / 3.57%**, and cart coverage was **55.57% / 55.88%** (validation / evaluation). Catalog coverage rounded to **0.02%** on both splits. Recall@K equals HitRate@K because one item is hidden per cart.

## Hadoop MapReduce baseline: verified full-data parity

Module 4 runs two real Hadoop Streaming jobs on HDFS/YARN: (1) count singleton items and baskets; (2) prune infrequent items and count frequent pairs, computing support, directional confidence and lift. In the separately executed **full-data** benchmark it used all **3,214,874** historical training baskets, support **0.005** (minimum frequency **16,075**), and confidence **0.10**.

| Correctness check | Hadoop MapReduce | Spark FP-Growth |
| --- | ---: | ---: |
| Frequent pairs | 74 | 74 |
| One-to-one directional rules | 92 | 92 |
| Pair count mismatches | 0 | 0 |
| Frequent-pair Jaccard | 1.0 | 1.0 |

The full-data metric and rule comparisons passed. Module 4 persists a verified benchmark under `hdfs://spark-master:9000/cp422/output/mapreduce/full/benchmark_metrics`. Observed runtime was **67.26 s** for the two Hadoop jobs, **16.30 s** for Spark FP-Growth fitting, and **307.97 s** for cumulative Spark fit plus output materialization. Hadoop time excludes input export; Spark materialization includes counting itemsets/rules; the algorithms support different itemset sizes. **These are not directly equivalent runtime measurements.**

## Running the notebook on the configured cluster

The development environment is the upstream [cmdviegas/hadoop-spark](https://github.com/cmdviegas/hadoop-spark) Docker project with local configuration changes: Hadoop 3.4.1; Spark 3.5.8 on YARN; one worker; HDFS replication factor 1; YARN node memory 8,192 MB; maximum container allocation **6,144 MB**.

The master notebook initializes its Spark session with one executor, one core, a **3 GB heap** and 512 MB executor overhead. If your Jupyter kernel already initialized Spark with different memory, **restart the kernel** before running the first notebook cell.

Open `notebook/CP422_MarketBasket.ipynb` in the Docker-hosted Jupyter kernel. In the notebook:

- `RUN_ETL = True` rebuilds ETL Parquet from raw HDFS CSVs.
- `RUN_FP_TRAINING = True` trains and persists the FP-Growth model.
- Set both to `False` **only when the matching ETL and model HDFS artifacts already exist**; this Modules 1–3 fast path was successfully executed top-to-bottom on 29 Nov 2026.
- `RUN_M5_EVALUATION = True` recomputes the ranked validation and reserved evaluation metrics; set to `False` only when using previously verified outputs for a faster demo.
- `RUN_M4_HADOOP = True` exports the complete training split, stops Spark to release YARN containers, executes both Hadoop Streaming jobs, restarts Spark, verifies pair/rule parity, times a separate FP-Growth fit/materialization, and saves the benchmark. Set to `False` only if the corresponding full-data Hadoop outputs and verified benchmark already exist in HDFS.

The full training path had been tested during development, but the reorganized notebook was last smoke-tested via its saved-artifact path; a final clean-kernel, train-from-scratch regression is still needed for complete reproduction assurance.

## Tests

From within the configured `spark-master` Docker container:

```bash
cd /home/myuser/myfiles/E-Commerce-Basket-Recommender
python -m pytest tests/ -q
```

ETL (14), FP-Growth (11), and Module 5 (16) previously passed **41/41 tests** together. Module 4 reached **28 passing unit/regression tests** before notebook integration, with one new notebook-structure test added afterward. The two real Hadoop Streaming jobs and their full-data exact parity comparison also passed. Run the entire expanded suite and smoke-test the integrated notebook before merging into `main`.

## Remaining tasks before submission

- Verify Module 4's newly integrated notebook cells, especially its cached fast path and correct Spark stop/restart behavior during a complete rebuild.
- Re-run the expanded master notebook from a clean Jupyter kernel and verify all sections, including Module 5 ranked outputs and Module 4 benchmark loading.
- Package a reproducible Docker Compose setup and configuration files, upload script, and full clean-machine execution instructions; the current `infrastructure/` directory is a placeholder.
- Confirm fresh-kernel notebook execution, test suites, and final ZIP contents.

## Credits and AI disclosure

The initial infrastructure derives from the open-source [cmdviegas/hadoop-spark project](https://github.com/cmdviegas/hadoop-spark); retain applicable license and attribution notices in the final packaging. The original ETL and FP-Growth teammate contributions are preserved in Git history, with their original AI acknowledgments. The current `modules/etl.py` and `modules/fpgrowth.py` include their refactoring disclosures. Module 5 retains its teammate's attribution in source, alongside the team integration changes.

The instructor's direction was to use AI support for technical execution/instructions **not for writing the project report**; the team must author that report independently.
