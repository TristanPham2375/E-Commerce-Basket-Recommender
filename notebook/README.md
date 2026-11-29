# Master notebook

**`CP422_MarketBasket.ipynb`** is the single integrated executable notebook for the tested ingestion, ETL, and FP-Growth modules. The former `member3_fpgrowth.ipynb` was removed because it duplicated older experimental code and used obsolete HDFS paths; its history is still accessible in Git.

Open this notebook with the Docker-hosted Jupyter kernel on the configured Spark-on-YARN cluster.

## Running

The notebook initializes Spark with a tested 3 GB executor heap. A fresh Jupyter kernel is required when changing resource settings.

- **Reproduce from raw HDFS CSVs:** Keep `RUN_ETL = True` and `RUN_FP_TRAINING = True`.
- **Fast saved-artifact demonstration:** Set both switches to `False` if the processed ETL tables and trained FP-Growth model already exist in HDFS.

Follow cell order from top to bottom. The saved-artifact demonstration path ran successfully on November 29, 2026. The reconstructed full retraining path still needs a final fresh-kernel test.

Module 5's teammate code is maintained in `modules/member5_recommender.py`. It is not yet integrated with this notebook; its product-ID types, top-K metrics and Spark 3.5.8 compatibility must be checked first.

For cluster setup, data paths, model metrics, tests and remaining submission work, refer to the [root README](../README.md).
