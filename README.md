# Collaborative E-Commerce Market Basket Recommender System

**CP422 — Programming for Big Data | Group 9 | Wilfrid Laurier University**

A distributed Instacart market-basket recommendation project built with Hadoop HDFS,
Hadoop YARN, Apache Spark (PySpark), and JupyterLab. The project combines basket
construction, frequent itemset mining, recommendation generation, and model evaluation.

> **Status (November 28, 2026):** ETL is validated on the full dataset. The FP-Growth,
> MapReduce baseline, recommendation modules, final notebook, and packaged one-command
> Docker setup are in progress. Do not treat this branch as a finished submission.

## Architecture

1. **Raw input:** Six original Instacart CSV files stored in HDFS.
2. **Distributed ETL:** `modules/etl.py` validates records, joins product metadata,
   and constructs unique, deterministically ordered shopping baskets.
3. **Mining:** Spark MLlib FP-Growth and Hadoop Streaming/MapReduce baseline (in progress).
4. **Evaluation:** Training baskets from historical `prior` orders; the labeled future
   `order_products__train` orders are deterministically divided into validation
   (20%) and final evaluation (80%) partitions by user ID. The official unlabeled
   `test` orders are excluded from metric calculation.
5. **Orchestration:** A master Jupyter notebook (integration in progress) will call
   version-controlled Python modules and show saved execution results.

### Project layout

```text
modules/etl.py             Distributed ETL and HDFS Parquet output
tests/test_etl.py          Synthetic-data regression / correctness tests
notebook/                 Master notebook will be added here
infrastructure/           Reproducible Docker Compose setup to be added
requirements.txt          Python dependencies for local test development
.gitignore                Excludes raw datasets, derived data and local secrets
```

## Dataset and storage

Source: [Instacart Market Basket Analysis](https://www.kaggle.com/competitions/instacart-market-basket-analysis/data).

Download the six CSVs separately. Raw datasets must **not** be committed to GitHub.

Current integration cluster hostnames and paths:

```text
HDFS raw CSV directory: hdfs://spark-master:9000/cp422/raw/
HDFS ETL output root:   hdfs://spark-master:9000/cp422/processed/etl/
```

The ETL produces Parquet dataset **directories**: `transactions/`, `baskets/`,
and `products/`, plus `metrics/`. Output tables have a `split` column
(`train`, `validation`, or `evaluation`). The ETL rewrites only its named
processed directories; raw CSV files are never overwritten.

## Running ETL on an already configured cluster

The working integration environment uses **Spark 3.5.8**, Hadoop **3.4.1**,
one YARN worker, and an HDFS replication factor of 1.

From a notebook attached to the Docker-hosted Spark kernel:

```python
import sys
sys.path.insert(0, "/home/myuser/myfiles/E-Commerce-Basket-Recommender/modules")
from etl import run_etl

result = run_etl(
    spark=spark,  # an existing SparkSession configured with master=yarn
    raw_root="hdfs://spark-master:9000/cp422/raw",
    output_root="hdfs://spark-master:9000/cp422/processed/etl",
    validation_fraction=0.20,
)
baskets_df = result["baskets"]
baskets_df.groupBy("split").count().show()
```

ETL outputs from the November 28, 2026 integration test:

| Split | Baskets |
| --- | ---: |
| train | 3,214,874 |
| validation | 26,084 |
| evaluation | 105,125 |
| **Total** | **3,346,083** |

The verified output contained **33,819,106 transactions**, no duplicate
order baskets, and no empty baskets. ETL wall-clock time on the shared
development cluster was about **180.4 seconds**.

## Automated tests

The ETL test suite runs against synthetic CSVs and a local Spark session.
It is separate from the full HDFS integration test.

```bash
docker exec spark-master bash -lc \
  'cd /home/myuser/myfiles/E-Commerce-Basket-Recommender && python -m pytest tests/test_etl.py -q'
```

The refactored ETL passed **14 tests on Spark 3.5.8**. Use a new branch
and rerun the tests before merging changes into `main`.

## Reproducibility work still to complete

Before grading, this repository will include its finalized Docker Compose
configuration, pinned runtime dependencies, an ingestion/bootstrap script,
the master notebook, and one-command/step-by-step clean-machine execution
instructions. The currently running development cluster was initially
configured from the upstream project and is not yet recreated solely by
cloning this repository.

## Attribution and AI assistance

- Initial container infrastructure based on
  [cmdviegas/hadoop-spark](https://github.com/cmdviegas/hadoop-spark).
  Retain upstream license notices and document local Docker/Hadoop adjustments
  when infrastructure files are added.
- The initial Member 2 ETL implementation, notebook, and tests were contributed
  to the project by a team member. The original implementation is available
  in the repository's Git history.
- Member 2's original files disclose assistance from OpenAI Codex. The ETL
  refactor and updated tests disclose OpenAI ChatGPT assistance in source headers.
  Review and independently validate generated code before submission.

**Course requirement:** The instructor has allowed AI assistance for
execution/setup instructions, but **not for writing the project report**.
Report text must be written by the team, with required disclosures and
attribution supplied by the students.
