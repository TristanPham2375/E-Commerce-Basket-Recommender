# Integrated master notebook

`CP422_MarketBasket.ipynb` is the **single** notebook for HDFS ingestion, tested Spark ETL, persisted FP-Growth mining, and Module 5's ranked recommendation/evaluation workflow. All reusable logic lives in `modules/`; the old duplicate Module 3 notebook was removed and remains accessible in Git history.

Open this notebook with a **fresh Docker-hosted Jupyter kernel on Spark/YARN**. The tested resource configuration uses a 3 GB Spark executor heap and one executor core.

## Execution switches

- `RUN_ETL = True`: read the six original HDFS CSVs, rerun ETL, and save processed Parquet.
- `RUN_FP_TRAINING = True`: fit 0.5%-support / 10%-confidence FP-Growth on historical baskets, validate, and save model artifacts.
- `RUN_M5_EVALUATION = True`: compute ranked HitRate@5/10/20, Recall@K, **cart coverage** and **catalog coverage** on future validation and reserved evaluation orders.

For a faster demonstration on an existing configured cluster, set `RUN_ETL=False`, `RUN_FP_TRAINING=False`, and optionally `RUN_M5_EVALUATION=False`. The first two require previously persisted ETL and final model artifacts in HDFS. Module 5's serving and illustrative sample cells can run without retraining.

## Verified results and testing status

The Module 5 functions and their 16 synthetic regression tests passed on the actual Spark 3.5.8 environment. Standalone full-data validation (24,718 eligible future carts) and reserved evaluation (99,646) executed successfully against our persisted 92 association rules.

| Metric | Validation | Held-out evaluation |
| --- | ---: | ---: |
| HitRate@5 | 3.51% | 3.38% |
| HitRate@10 | 3.71% | 3.57% |
| Cart coverage | 55.57% | 55.88% |
| Catalog coverage | 0.02% | 0.02% |

The Module 5 code **has been added to this notebook on `integration/module5`**, but a fresh-kernel top-to-bottom notebook execution is **not yet completed**. The original Modules 1–3 fast-loading notebook was previously tested successfully. The final clean-machine Docker setup and Module 4 baseline remain separate outstanding tasks.

Refer to the [project README](../README.md) for HDFS paths, model selection details, tests and packaging limitations.
