# Integrated CP422 master notebook

**File:** [CP422_MarketBasket.ipynb](CP422_MarketBasket.ipynb)

This single 35-cell notebook integrates Hadoop HDFS ingestion, Module 2 PySpark ETL, Module 3 FP-Growth, Module 4's **independent real Hadoop Streaming MapReduce baseline**, and Module 5 ranked shopping-cart recommendations and holdout evaluation. Reusable implementations live under <code>../modules/</code> and all four components have matching regression tests under <code>../tests/</code>.

Run the notebook in **Docker-hosted JupyterLab at http://127.0.0.1:8888/lab** with a fresh Python kernel. It relies on the YARN/HDFS addresses and resource settings provided by the [portable infrastructure](../infrastructure/README.md), not local Spark execution in VS Code.

## Prerequisites

- Master and worker containers running and [health check](../infrastructure/README.md#3-verify-container-and-service-readiness) passed.
- Six Instacart CSVs uploaded into HDFS under <code>/cp422/raw</code>.
- PySpark 3.5.8 running in Docker; the first code cell submits a small YARN Spark count to verify execution.
- One YARN worker with **8,192 MB node capacity** and maximum allocation **6,144 MB**. The notebook requests **one Spark executor, one CPU core, 3 GB heap, and 512 MB memory overhead**.
- If Spark already started with different settings, restart the **notebook kernel** before executing the initial Spark setup cell.

## Full build vs. saved-results demonstration

For a **first full execution** on a new cluster, the four switches in their corresponding notebook cells must be:

~~~python
RUN_ETL = True
RUN_FP_TRAINING = True
RUN_M5_EVALUATION = True
RUN_M4_HADOOP = True
~~~

Execution proceeds in this order:

1. Validate the Spark/YARN session and read the six original HDFS CSV inputs.
2. Rebuild cleaned transaction, product, and basket Parquet data.
3. Fit, validate and persist Spark FP-Growth at **support = 0.005**, **confidence = 0.10**.
4. Load saved model artifacts and verify persistence and explainable association rules.
5. Export **all historical training baskets** for independent Hadoop Streaming MapReduce.
6. **Stop Spark**, run two Hadoop/YARN jobs, **restart Spark**, then perform exact frequent-pair and directional-rule comparisons and persist the benchmark.
7. Reload saved rules and baskets in the active Spark session, produce ranked shopping-cart recommendations, evaluate HitRate@K/Recall@K/coverage, and optionally demonstrate interactive carts.

The Module 4 stop/restart is deliberate: this one-worker YARN environment may not be able to run a Spark executor and Hadoop containers simultaneously. If the Hadoop phase fails, restore the Spark session before proceeding.

For a faster **demonstration after a full successful build**, you may set <code>RUN_ETL=False</code>, <code>RUN_FP_TRAINING=False</code>, and <code>RUN_M4_HADOOP=False</code>, and optionally <code>RUN_M5_EVALUATION=False</code>. These switches rely on **existing persisted HDFS files**; they will not create the missing outputs on a newly installed device.

## Reference results from the original Windows/WSL2 cluster

| Result | Verified value |
|---|---:|
| Historical training baskets | 3,214,874 |
| Validation baskets | 26,084 |
| Reserved evaluation baskets | 105,125 |
| FP-Growth frequent itemsets | 326 |
| FP-Growth directional rules | 92 |
| MapReduce and FP-Growth frequent pairs | 74 each |
| One-to-one directional rules | 92 each |
| Pair-count mismatches | 0 |
| Frequent-pair Jaccard similarity | 1.0 |
| Module 5 HitRate@5, validation / evaluation | 3.51% / 3.38% |
| Module 5 cart coverage, validation / evaluation | 55.57% / 55.88% |

The **two Hadoop Streaming stages took 67.26 seconds** excluding Spark input export. FP-Growth fitting took **16.30 seconds**, and cumulative fitting plus materialization took **307.97 seconds**. These are **not comparable end-to-end runtimes** because the timed scopes and algorithmic outputs differ.

See the [project README](../README.md) for the complete threshold comparison and evaluation details.

## Regression tests

From a **host terminal** with the cluster running:

~~~bash
docker exec spark-master bash -lc 'cd /home/myuser/myfiles/E-Commerce-Basket-Recommender && python -m pytest tests/ -q'
~~~

The original development environment passed **70/70 tests**: ETL 14, FP-Growth 11, MapReduce 29, and Recommender 16. Run them again on a fresh image. Unit tests verify logic and notebook structure but **cannot replace full Hadoop/YARN execution**.

## Reproducibility status and usage constraints

- The saved-artifact master notebook path and full-data Hadoop comparison were verified on the original development machine.
- A complete fresh-device installation and notebook rebuild (especially on Apple Silicon) still need execution evidence.
- Keep raw datasets, model HDFS data, and generated artifacts out of Git.
- This notebook is executable technical evidence. The course report and analysis must be authored independently by the team under the instructor's guidance.

## Interactive live-cart demonstration (Section 6.3)

The integrated notebook now includes a **read-only, on-demand shopping-cart prototype** immediately after Module 5. It uses the exact association-rule ranking policy as `modules/recommender.py`, but loads the small rules table and product catalog into Python memory once to avoid a Spark action for every cart request.

For a quick demonstration **on a cluster where the model and ETL outputs are already saved in HDFS**:

1. Open the main notebook in the **Docker-hosted JupyterLab kernel**.
2. Run the first Spark/YARN setup code cell in Section 0 (it performs a `spark.range(1000).count()` smoke test).
3. Run the first code cell in **Section 6.3** once; it reads `hdfs://spark-master:9000/cp422/models/fpgrowth_support_005_conf_010/association_rules` and `/cp422/processed/etl/products` into memory.
4. Edit `CART_PRODUCT_IDS = [26209]` in the second code cell of Section 6.3, and rerun **only that cell** to see named Top-5 recommendations and measured in-memory request time. Use an ID from the displayed product catalog for other carts. Empty-result carts are valid when no rules apply.

No model retraining, HDFS writes, external packages beyond the Docker image, or MapReduce work is triggered by these cart requests. Inference timing excludes the initial HDFS loading and is **not a benchmark of production checkout API response latency**. For a full fresh-environment reproduction, complete the earlier ETL/model-building sections first.

**Submission notebook versions:** `submission/CP422_MarketBasket_Executed_Demo.ipynb` now has all 18 current code cells (including reordered Modules 4/5 and live-cart Section 6.3). It retains 15 historical outputs from exact source-matching cells; the updated Module 5 loading cell and the two live-cart cells are unexecuted until run on the cluster. `submission/CP422_MarketBasket_Historical_Executed.ipynb` preserves the earlier 16/16-output snapshot. For a clean full rebuild, use the current master notebook with all rebuild switches enabled; the updated demonstration uses existing HDFS artifacts.
