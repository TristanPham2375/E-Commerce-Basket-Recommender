# Integrated master notebook

`CP422_MarketBasket.ipynb` is the **single** execution notebook for HDFS ingestion, tested Spark ETL, persisted FP-Growth, Module 5's ranked recommendation/evaluation, and Module 4's **independent two-stage Hadoop Streaming Apriori frequent-pair baseline**. Tested implementations live in `modules/`, while the Hadoop mappers/reducers are version-controlled under `modules/mapreduce_streaming/`.

Open this notebook in a **fresh Docker-hosted Jupyter kernel on Spark/YARN**. The development cluster has one YARN worker (8,192 MB node capacity), and Spark uses a single executor with a 3 GB heap, 512 MB overhead and one core.

## Execution switches

- `RUN_ETL = True`: read the six raw HDFS Instacart CSVs, rebuild cleaned transactions/baskets/product Parquet.
- `RUN_FP_TRAINING = True`: train historical-basket FP-Growth using 0.5% support / 10% confidence, validate, and save model.
- `RUN_M5_EVALUATION = True`: evaluate ranked HitRate@K, Recall@K, cart/catalog coverage on validation and reserved evaluation baskets.
- `RUN_M4_HADOOP = True`: export **all** training baskets, stop Spark, run two YARN Hadoop Streaming stages, restart Spark, verify exact parity with saved FP-Growth, separately measure FP-Growth fit and materialization, and persist results under `hdfs://spark-master:9000/cp422/output/mapreduce/full/`.

For a **fast demo on an already populated HDFS cluster**, set `RUN_ETL=False`, `RUN_FP_TRAINING=False`, `RUN_M4_HADOOP=False`; optionally set `RUN_M5_EVALUATION=False` if its completed evaluation is already documented. The reload path **requires existing data, saved FP-Growth artifacts, and the full Module 4 benchmark/pair outputs**. On a fresh cluster with uploaded raw CSVs, enable the rebuild switches.

**YARN resource caveat:** the full Module 4 notebook section explicitly stops and restarts Spark around Hadoop Streaming. Do not run another Spark action while Hadoop is holding the one worker's containers. This is intentional and prevents resource starvation. If the Hadoop stage fails, restore the Spark session before continuing.

## Full-data Module 4 verification

The separately executed full-data Hadoop run processed **3,214,874 historical training baskets** with minimum support count **16,075**. Against the saved final FP-Growth model:

| Verification | Result |
| --- | ---: |
| Frequent pairs (Hadoop / Spark) | 74 / 74 |
| One-to-one association rules (Hadoop / Spark) | 92 / 92 |
| Frequent-pair Jaccard | 1.0 |
| Pair-count mismatches | 0 |
| Metric and directional-rule parity | Passed |

Observed benchmark timings on the one-worker development cluster:

| Measurement | Duration |
| --- | ---: |
| Hadoop Streaming: Stage 1 + Stage 2 only | 67.26 seconds |
| Spark FP-Growth estimator fitting | 16.30 seconds |
| Spark FP-Growth fit + output materialization | 307.97 seconds |

**Not a like-for-like speed ranking:** Hadoop excludes Parquet-to-text export; the Spark materialization timing includes counting frequent itemsets and rules; FP-Growth handles larger itemsets while the Hadoop baseline mines pairs only.

Module 5 separately achieved **HitRate@5 = 3.51%** on validation and **3.38%** on reserved evaluation, with cart coverage **55.57% / 55.88%**. Its 16 regression tests passed against Spark 3.5.8.

## Tests and outstanding verification

```bash
cd /home/myuser/myfiles/E-Commerce-Basket-Recommender
python -m pytest tests/ -q
```

Modules 2, 3 and 5 have **41 previously passing tests**. Module 4 had **28 passing tests** after the benchmark-persistence work, and an additional notebook-integration syntax test has been added; run the complete suite after pulling the latest integration branch.

The real Hadoop Streaming dry run (32,532 baskets) and full-data run succeeded separately. The newly integrated Module 4 notebook section must still be smoke-tested, and the reproducible Docker/bootstrap configuration and clean-device deployment are still pending.

This notebook is an executable technical artifact, **not** the team's separately authored project report.
