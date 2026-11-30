# Collaborative E-Commerce Market Basket Recommender System

**CP422 Programming for Big Data · Group 9 · Wilfrid Laurier University**

A distributed market-basket mining and product recommendation system built with the 2017 Instacart dataset, Hadoop HDFS/YARN, Apache Spark 3.5.8 (PySpark), Hadoop Streaming MapReduce, and JupyterLab.

**Verification:** All **70 regression tests passed** on the original Windows/WSL2 development cluster. The full-data Hadoop Streaming comparison, FP-Growth and ranked recommendation evaluations, and 16-cell saved-artifact notebook demonstration were also verified there. The complete Docker environment, **35-cell / 18-code-cell source notebook**, modules, tests and setup instructions are included in this repository. The latest notebook additionally includes a **not-yet-runtime-verified interactive cart demo** in Section 6.3. The portable installer has been statically checked, but full fresh-device execution must be verified on each target environment.

**For instructors and reviewers:** Start with [00_READ_ME_FIRST.md](00_READ_ME_FIRST.md) to choose between the two notebooks. The updated `submission/CP422_MarketBasket_Executed_Demo.ipynb` contains the **current 18-code-cell notebook, Module 4 before Module 5, and the interactive live-cart section**. It retains **15 saved outputs from exact code-matching cells plus two newly executed live-cart outputs (17/18 code cells with outputs)**. The updated Module 5 loading cell is the only unexecuted cell; a full reordered end-to-end run has not yet been verified. The runnable source notebook intentionally has cleared outputs for a clean rebuild.

## Quick start

**Prerequisites:** Git, Docker Desktop/Engine with Docker Compose v2, Bash, Python 3, a reliable internet connection, and sufficient RAM/disk space. Recommended: **16 GB or more system RAM**, adequate Docker memory allocation, and **40–50 GB free disk space** for images, downloads, and datasets.

Supported setup approaches:
- **Windows:** Run the commands below from **WSL2 Ubuntu**, with Docker Desktop's WSL integration enabled. Native PowerShell setup is not supported by these shell scripts.
- **macOS (Intel or Apple Silicon):** Run the commands from **Terminal** with Docker Desktop running. The scripts include a Linux-container fallback for macOS LibreSSL password hashing. Full Apple Silicon compatibility has **not yet been tested**.
- **Linux:** Run from Bash with a working Docker Engine/Compose installation.

~~~bash
git clone https://github.com/TristanPham2375/E-Commerce-Basket-Recommender.git
cd E-Commerce-Basket-Recommender
bash infrastructure/cluster/install.sh
bash infrastructure/cluster/healthcheck.sh
~~~

Installation is designed for a **new device with no existing <code>spark-master</code> or <code>spark-worker-1</code> containers**. Do not run the installer on a machine already hosting this cluster. The installer has passed syntax and Compose checks but not a complete clean-machine installation test.

**Detailed setup, dataset, troubleshooting, and data-preservation instructions:** [Infrastructure guide](infrastructure/README.md).

When running, open [JupyterLab](http://127.0.0.1:8888/lab) and the notebook at <code>notebook/CP422_MarketBasket.ipynb</code>.

## Repository structure

~~~text
.
├── 00_READ_ME_FIRST.md           # Marker-facing submission and execution guide
├── infrastructure/
│   ├── README.md                  # Windows / macOS / Linux setup and troubleshooting
│   └── cluster/                   # Dockerfile, Hadoop/Spark configuration, scripts
├── modules/
│   ├── etl.py                     # Cleaning, validation, baskets, HDFS Parquet
│   ├── fpgrowth.py                # Training, rule mining, validation
│   ├── mapreduce.py               # Real Hadoop Streaming baseline and parity checks
│   ├── mapreduce_streaming/       # Mapper/reducer scripts executed by YARN
│   └── recommender.py             # Ranked recommendations and evaluation
├── notebook/
│   ├── CP422_MarketBasket.ipynb   # 18-code-cell integrated notebook + live-cart demo
│   └── README.md                  # Notebook execution modes
└── submission/
    └── CP422_MarketBasket_Executed_Demo.ipynb  # Current demo; 17 saved outputs
├── tests/
│   ├── test_etl.py
│   ├── test_fpgrowth.py
│   ├── test_mapreduce.py
│   └── test_recommender.py
└── requirements.txt              # Optional local test dependencies
~~~

All implementation files have consistent module names and matching <code>test_*.py</code> test names. The four Python modules are integrated into the single master notebook.

## Architecture and data separation

1. **HDFS ingestion:** Six original Instacart CSV files are uploaded to <code>/cp422/raw</code>, using [the dataset upload script](infrastructure/README.md#4-download-and-upload-instacart).
2. **Module 2 — ETL:** Distributed PySpark validation, deduplication, joins, clean transactions, product metadata, and baskets persisted as HDFS Parquet.
3. **Module 3 — FP-Growth:** Spark MLlib fits on *historical* <code>prior</code> baskets and mines frequent itemsets and directional rules. Model, itemsets, rules, and metrics are saved to HDFS.
4. **Module 4 — independent MapReduce baseline:** Two genuine Hadoop Streaming/YARN jobs calculate singleton counts and frequent pairs; outputs are compared with the saved FP-Growth model. This baseline **does not serve recommendations**.
5. **Module 5 — Recommender:** Applicable rules are scored using **confidence × lift**; products already in the cart are excluded, candidates are deduplicated, and Top-K recommendations are evaluated on future orders.

**Leakage prevention:** Historical <code>prior</code> orders alone are used for fitting. Official Instacart labeled future <code>train</code> orders are partitioned deterministically by user into validation and reserved evaluation sets. Unlabeled official <code>test</code> orders are excluded from labeled evaluation. Each eligible future basket has one deterministically chosen product hidden for recommendation evaluation.

The raw dataset source is [Instacart Market Basket Analysis](https://www.kaggle.com/competitions/instacart-market-basket-analysis/data). Download and extract **all six** required CSVs; do not add raw datasets or generated HDFS outputs to Git.

## Verified results on the original development cluster

### Module 2 — ETL

| Dataset | Baskets |
|---|---:|
| Historical training | 3,214,874 |
| Validation | 26,084 |
| Reserved evaluation | 105,125 |
| **Total** | **3,346,083** |

ETL produced **33,819,106 transaction records** and no duplicate/empty output baskets.

### Module 3 — FP-Growth tuning

| Minimum support | Minimum confidence | Frequent itemsets | Rules | Cart coverage | HitRate@any |
|---|---|---:|---:|---:|---:|
| 1.0% | 30% | 116 | 2 | 5.23% | 0.20% |
| 0.5% | 30% | 326 | 5 | 9.14% | 0.37% |
| **0.5%** | **10%** | **326** | **92** | **55.57%** | **3.71%** |

Selected model: **support = 0.005, confidence = 0.10**. Of 24,718 eligible validation carts, 13,737 received a recommendation and 916 recovered the hidden item. Mean rule lift was **2.233** (91/92 rules had lift above 1).

**Interpretation:** HitRate@any is unranked and is not equivalent to precision or Top-K predictive accuracy. The chosen thresholds are a trade-off among the tested configurations, not a proven global optimum.

### Module 5 — Ranked recommendations

| Metric | Validation | Reserved evaluation |
|---|---:|---:|
| Eligible carts | 24,718 | 99,646 |
| HitRate@5 | 3.51% | 3.38% |
| HitRate@10 | 3.71% | 3.57% |
| Cart coverage | 55.57% | 55.88% |
| Catalog coverage | ~0.02% | ~0.02% |

Recall@K equals HitRate@K under this **single-hidden-item** protocol. The narrow set of frequent rules limits catalog coverage; the model is best viewed as an interpretable association-rule recommender rather than a general personalized ranking system.

### Module 4 — Hadoop MapReduce versus FP-Growth

Both methods processed the **same 3,214,874 training baskets**, using support **0.005** (minimum count **16,075**) and confidence **0.10**.

| Correctness check | Hadoop MapReduce | Spark FP-Growth |
|---|---:|---:|
| Frequent pairs | 74 | 74 |
| One-to-one directional rules | 92 | 92 |
| Pair-count mismatches | 0 | 0 |
| Frequent-pair Jaccard similarity | 1.0 | 1.0 |
| Counts, rule sets and metrics | Verified | Verified |

**Observed times:** Hadoop stages 1+2 **67.26 s**, FP-Growth fit **16.30 s**, and FP-Growth fit plus output materialization **307.97 s**.

**These measurements are not an apples-to-apples speed comparison:** Hadoop timing omits Spark's export to Hadoop text input; Spark materialization includes reading/counting model outputs; and FP-Growth can mine larger itemsets whereas the Hadoop baseline intentionally stops at pairs. Reproduction time depends on hardware.

## Execution evidence and grading

The group submitted two notebook forms for different purposes:

1. **Runnable source:** [`notebook/CP422_MarketBasket.ipynb`](notebook/CP422_MarketBasket.ipynb) has the full rebuild switches enabled and no saved execution outputs. It is the definitive executable code for evaluation, with all supporting modules in `modules/`.
2. **Saved-artifact demonstration:** `submission/CP422_MarketBasket_Executed_Demo.ipynb` is included in the **MyLS code ZIP**. It contains the **same 18 code cells as the current source notebook** (including live-cart Section 6.3), with saved outputs in **15 unchanged cells from an earlier run plus two newly executed live-cart cells**. Its updated Module 5 loading cell remains without saved output; the current notebook has **not** been run top-to-bottom. The demo reuses existing HDFS artifacts (`RUN_ETL=False`, `RUN_FP_TRAINING=False`, `RUN_M4_HADOOP=False`) rather than retraining all data.

**To inspect the outputs**, extract the submitted ZIP and open the notebook under `submission/` in VS Code or JupyterLab. Don't use Run All merely to read saved outputs. **To rerun the workflow**, follow the [infrastructure guide](infrastructure/README.md) and use the *source* notebook with rebuild switches enabled. The professor's requested live demonstration is separate from the saved output record.

## Execute and test

On a fresh cluster, first upload the Instacart CSVs with <code>bash infrastructure/cluster/upload_data.sh</code> (see the infrastructure guide). Open the [master notebook](notebook/CP422_MarketBasket.ipynb) through the **Docker-hosted JupyterLab kernel**, not a separate VS Code local kernel.

For a first full run, use <code>RUN_ETL=True</code>, <code>RUN_FP_TRAINING=True</code>, <code>RUN_M5_EVALUATION=True</code>, and <code>RUN_M4_HADOOP=True</code> in their corresponding cells. A read-only fast demonstration can use saved HDFS artifacts and set those switches to <code>False</code> where supported. See [Notebook guide](notebook/README.md) for details.

Run the regression suite from a host terminal once the cluster is running:

~~~bash
docker exec spark-master bash -lc 'cd /home/myuser/myfiles/E-Commerce-Basket-Recommender && python -m pytest tests/ -q'
~~~

**Verified on the original environment:** **70/70 passed** — ETL 14, FP-Growth 11, Hadoop MapReduce 29, and Recommender 16. Fresh-image tests must be rerun after any Docker rebuild.

## Interactive shopping-cart demo (Section 6.3)

The [integrated notebook](notebook/CP422_MarketBasket.ipynb) includes an **interactive, on-demand cart recommendation prototype** for the video demonstration. The demo was executed on the working YARN/HDFS cluster using the saved rule model; the observed in-memory Limes-cart inference was 7.34 ms. This does not establish production end-to-end latency or a full pipeline rerun. After the saved FP-Growth association rules and cleaned product catalog are available in HDFS, run the Spark initialization cell and the **first code cell in Section 6.3 once** to load the small trained rule set and catalog into Python memory. Then edit `CART_PRODUCT_IDS = [26209]` in the following cell and rerun that cell to display Top-5 recommended products, confidence, lift, score, and measured in-memory inference latency. No retraining or Spark job is needed for subsequent cart requests. [Step-by-step instructions](notebook/README.md#interactive-live-cart-demonstration-section-63).

This is a **notebook-based interactive serving prototype**, not a hosted e-commerce API or a demonstrated production real-time checkout service. Inference timing does not include initial HDFS/model loading or network overhead.

## Credits, provenance, and AI disclosure

Docker/Hadoop/Spark infrastructure adapted from [cmdviegas/hadoop-spark](https://github.com/cmdviegas/hadoop-spark); upstream licenses are retained under <code>infrastructure/cluster/</code>. Original teammate contributions and prior module versions remain available in Git history. Module-level AI assistance acknowledgments are preserved in source files.

AI tools were used for coding assistance, debugging, integration, and validation. Per course guidance, the team authors the **academic project report independently**; this repository README is technical documentation rather than that report.
