# CP422 — Reproducible Hadoop and Spark Environment

## Requirements

- Windows with WSL2 Ubuntu and Docker Desktop, or Linux with Docker
- Docker Compose v2
- At least 16 GB RAM recommended
- At least 25 GB free disk space recommended
- Git, Bash, Python 3, OpenSSL and internet access

## 1. Clone the repository

Clone:
https://github.com/TristanPham2375/E-Commerce-Basket-Recommender

For testing before the infrastructure branch is merged, switch to:
`infrastructure/portable-cluster`

## 2. Install Hadoop and Spark

From the project repository root, run:

`bash infrastructure/cluster/install.sh`

The installer generates local configuration and credentials,
downloads Hadoop 3.4.1 and Spark 3.5.8, builds the Docker
image, and starts one master and one worker.

Do not run this installer alongside another cluster using
the same container names and ports.

## 3. Verify installation

Run:

`bash infrastructure/cluster/healthcheck.sh`

Expected: HDFS, YARN, Spark 3.5.8 and Jupyter checks pass.

Local web interfaces:
- Jupyter: http://127.0.0.1:8888/lab
- HDFS: http://127.0.0.1:9870
- YARN: http://127.0.0.1:8088
- Spark History: http://127.0.0.1:18080

Jupyter authentication is disabled. Use only on a trusted
local development machine; do not expose these ports publicly.

## 4. Prepare the Instacart dataset

Download from:
https://www.kaggle.com/competitions/instacart-market-basket-analysis/data

Extract these six CSV files into data/instacart/:
- aisles.csv
- departments.csv
- orders.csv
- products.csv
- order_products__prior.csv
- order_products__train.csv

Upload them to HDFS:

`bash infrastructure/cluster/upload_data.sh`

The script uploads into /cp422/raw and verifies file sizes.

## 5. Run the project notebook

Open notebook/CP422_MarketBasket.ipynb in the Docker-hosted
Jupyter environment.

For a fresh installation, set these notebook switches:
- RUN_ETL = True
- RUN_FP_TRAINING = True
- RUN_M5_EVALUATION = True
- RUN_M4_HADOOP = True

Run all cells in order.

The full-data workload is resource-intensive. Module 4 stops
and restarts Spark around the Hadoop Streaming jobs.

Only use the False switches when the corresponding previously
generated HDFS artifacts are available.

## 6. Run regression tests

Run inside the spark-master container, from the project folder:

`python -m pytest tests/ -q`

The previously verified suite contains 70 passing tests.

## 7. Safely stop and restart the cluster

From infrastructure/cluster/, stop existing containers without removing them:

`docker compose stop`

Restart the same containers with:

`docker compose start`

Avoid `docker compose down`, `down -v` and volume pruning: the worker container does not have a dedicated HDFS data volume, and removing containers can lose HDFS DataNode blocks. Keep the original six CSV files so HDFS can be rebuilt if needed.

## Reproducibility status

The project's algorithms, regression tests and master notebook
have passed on the original development cluster.

The portable Docker installation still requires a complete
fresh-device test.

## Attribution

Infrastructure adapted from:
https://github.com/cmdviegas/hadoop-spark

Original upstream license files are preserved in cluster/.

This guide documents technical execution, not the team's
separately authored academic project report.
