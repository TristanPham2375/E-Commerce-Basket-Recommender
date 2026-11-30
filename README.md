# Collaborative E-Commerce Market Basket Recommender System

**CP422 Programming for Big Data · Group 9 · Wilfrid Laurier University**

A distributed market-basket mining project using Instacart data, Hadoop HDFS, Hadoop YARN, Apache Spark (PySpark 3.5.8), and Jupyter.

> **Development status (29 Nov 2026):** Modules 2–3 are validated, and Module 5 has passed 16 unit tests on Spark 3.5.8 plus full-data ranking evaluation using the saved FP-Growth model. The master notebook on the `integration/module5` branch now includes Module 5, but its newly reorganized cells still need a final top-to-bottom run. Module 4's MapReduce baseline and self-contained Docker/bootstrap packaging remain unfinished. **This is not yet a clean-machine, one-command submission.**

## Project architecture

1. **HDFS raw data:** Six original Instacart CSV files under `hdfs://spark-master:9000/cp422/raw`.
2. **Module 2 — ETL:** `modules/etl.py` validates, joins and deduplicates raw records, writing transactions, product metadata, shopping baskets and metrics to HDFS.
3. **Module 3 — FP-Growth:** `modules/fpgrowth.py` trains on historical `prior` baskets, mines directional association rules, measures validation coverage and unranked hold-one-item-out hit rate, and saves the model plus supporting artifacts.
4. **Module 4 — MapReduce baseline:** A separate planned comparison component. It is *not a dependency* of Module 5's FP-Growth recommendations.
5. **Module 5 — Recommendation/evaluation:** `modules/member5_recommender.py` builds on the teammate contribution. It now accepts integer-ID FP-Growth rules, ranks candidates by confidence × lift, evaluates HitRate@K / Recall@K and both cart/catalog coverage against Module 3's deterministic future-basket holdout, and produces real grocery examples. **Full-data validation and reserved evaluation have been executed successfully on Spark 3.5.8.**

The master notebook, `notebook/CP422_MarketBasket.ipynb`, now integrates Modules 1–3 and 5 with separate training, serving, ranked evaluation, and qualitative-sampling sections. The newly added notebook cells still require a clean run after pulling the branch.

## Repository layout

```text
modules/etl.py                  Validated distributed data preparation
modules/fpgrowth.py             Validated FP-Growth and basic validation
modules/member5_recommender.py  Ranked serving, evaluation and sampling (tested)
notebook/CP422_MarketBasket.ipynb  Main runnable notebook (Modules 1–3, 5)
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

## Running the notebook on the configured cluster

The development environment is the upstream [cmdviegas/hadoop-spark](https://github.com/cmdviegas/hadoop-spark) Docker project with local configuration changes: Hadoop 3.4.1; Spark 3.5.8 on YARN; one worker; HDFS replication factor 1; YARN node memory 8,192 MB; maximum container allocation **6,144 MB**.

The master notebook initializes its Spark session with one executor, one core, a **3 GB heap** and 512 MB executor overhead. If your Jupyter kernel already initialized Spark with different memory, **restart the kernel** before running the first notebook cell.

Open `notebook/CP422_MarketBasket.ipynb` in the Docker-hosted Jupyter kernel. In the notebook:

- `RUN_ETL = True` rebuilds ETL Parquet from raw HDFS CSVs.
- `RUN_FP_TRAINING = True` trains and persists the FP-Growth model.
- Set both to `False` **only when the matching ETL and model HDFS artifacts already exist**; this Modules 1–3 fast path was successfully executed top-to-bottom on 29 Nov 2026.
- `RUN_M5_EVALUATION = True` recomputes the ranked validation and reserved evaluation metrics; set to `False` only when using previously verified outputs for a faster demo.

The full training path had been tested during development, but the reorganized notebook was last smoke-tested via its saved-artifact path; a final clean-kernel, train-from-scratch regression is still needed for complete reproduction assurance.

## Tests

From within the configured `spark-master` Docker container:

```bash
cd /home/myuser/myfiles/E-Commerce-Basket-Recommender
python -m pytest tests/test_etl.py tests/test_fpgrowth.py -q
```

The ETL (14 tests) and FP-Growth (11 tests) suites passed separately on Spark 3.5.8 during development. Module 5 passed **16 synthetic tests** on Spark 3.5.8 and has been executed on both full-data future partitions. Full run-from-top notebook verification after adding Module 5 remains to be done.

## Remaining tasks before submission

- Complete Module 4's planned Hadoop MapReduce baseline if required by the course rubric.
- Re-run the expanded master notebook from a clean Jupyter kernel and verify the new Module 5 cells, including qualitative samples and both full-data splits.
- Package a reproducible Docker Compose setup and configuration files, upload script, and full clean-machine execution instructions; the current `infrastructure/` directory is a placeholder.
- Confirm fresh-kernel notebook execution, test suites, and final ZIP contents.

## Credits and AI disclosure

The initial infrastructure derives from the open-source [cmdviegas/hadoop-spark project](https://github.com/cmdviegas/hadoop-spark); retain applicable license and attribution notices in the final packaging. The original ETL and FP-Growth teammate contributions are preserved in Git history, with their original AI acknowledgments. The current `modules/etl.py` and `modules/fpgrowth.py` include their refactoring disclosures. Module 5 retains its teammate's attribution in source, alongside the team integration changes.

The instructor's direction was to use AI support for technical execution/instructions **not for writing the project report**; the team must author that report independently.
