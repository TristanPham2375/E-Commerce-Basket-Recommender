# Portable Hadoop + Spark development cluster

This folder contains the reproducible Docker environment for the **CP422 Collaborative E-Commerce Market Basket Recommender System**. The installer is self-contained within this repository; the original upstream Docker cluster does **not** need to be cloned separately.

**Compatibility status:** The project ran successfully on Windows + WSL2 Ubuntu. The portable installer was checked for shell syntax and Docker Compose configuration. **Clean-device setup, native Mac Intel, and Apple Silicon execution are not yet fully tested.** Docker's multi-architecture support does not guarantee that every downloaded binary or Python package works identically on every platform.

## 1. Supported host workflows and prerequisites

| Host | Use this terminal | Docker requirement |
|---|---|---|
| Windows 10/11 | **WSL2 Ubuntu Bash**, not native CMD/PowerShell | Docker Desktop with WSL2 integration |
| macOS (Intel/Apple Silicon) | **macOS Terminal** or VS Code terminal | Docker Desktop for the correct chip |
| Linux | Bash | Docker Engine and Compose v2 |

- Install Git, Python 3, and Docker Compose v2. On macOS, Git may prompt to install Apple's Command Line Tools.
- **Recommended:** at least 16 GB host RAM, a Docker resource allocation allowing roughly 10–12 GB memory on a 16 GB host, 4 CPU cores, and **40–50 GB available disk**. Adjust to your machine. A Mac with 8 GB RAM is unlikely to complete the heavy distributed workload reliably.
- Keep Docker Desktop/Engine running. The installer pulls Alpine/Ubuntu images and downloads Hadoop/Spark archives over HTTPS.
- No host-level Hadoop, Java, PySpark, or local VS Code Python virtual environment is needed.
- On macOS, the built-in LibreSSL may lack SHA-512-crypt password hashing. <code>setup.sh</code> automatically falls back to Linux OpenSSL in a temporary Docker Alpine container.
- Our scripts rely on Bash, Linux commands **inside containers**, and the fixed container hostnames <code>spark-master</code> / <code>spark-worker-1</code>. The same repo is not intended to launch alongside another cluster with those names.

Install Docker Desktop: [Mac](https://docs.docker.com/desktop/setup/install/mac-install/) · [Windows](https://docs.docker.com/desktop/setup/install/windows-install/).

Check your host from the intended terminal:

~~~bash
git --version
python3 --version
docker --version
docker compose version
docker info
~~~

Docker commands must succeed before proceeding. To confirm the engine works:

~~~bash
docker run --rm hello-world
~~~

## 2. Clone and install

**Run these commands from your host terminal**, not inside a Docker container.

~~~bash
git clone https://github.com/TristanPham2375/E-Commerce-Basket-Recommender.git
cd E-Commerce-Basket-Recommender
git branch --show-current
bash infrastructure/cluster/install.sh
~~~

Expected branch: <code>main</code>.

The installer creates ignored local files <code>infrastructure/cluster/.env</code> and <code>.password</code>, generates Compose, checks configuration, downloads **Hadoop 3.4.1** and **Spark 3.5.8** with SHA-512 checksum verification, builds the Ubuntu-based image, and starts one master and one worker.

**Do not run <code>install.sh</code> on an existing running development cluster.** It intentionally refuses conflicting <code>spark-*</code> containers and the generated Compose file is device-local. Do not commit local secrets or generated Docker artifacts.

On Windows, keep the clone under the WSL Linux filesystem (for example <code>~/cp422/</code>) rather than under <code>/mnt/c</code>, if possible. On a Mac, use a regular folder under your home directory.

## 3. Verify container and service readiness

Once installation completes, from the repository root:

~~~bash
bash infrastructure/cluster/healthcheck.sh
~~~

Expected: master and worker containers are running, HDFS reports a live DataNode **and safe mode is OFF** (Spark event logs must be writable), YARN reports a running worker, Spark identifies itself as 3.5.8, and JupyterLab is reachable. The final line should read <code>CLUSTER HEALTH CHECK PASSED</code>.

| Web UI | Local URL |
|---|---|
| JupyterLab | http://127.0.0.1:8888/lab |
| HDFS NameNode | http://127.0.0.1:9870 |
| YARN ResourceManager | http://127.0.0.1:8088 |
| MapReduce History | http://127.0.0.1:19888 |
| Spark History | http://127.0.0.1:18080 |

The service health check does **not** submit an end-to-end Spark job. The notebook's initial <code>spark.range(1000).count()</code> smoke test additionally verifies Spark running on YARN.

## 4. Download and upload Instacart

The official data comes from [Kaggle: Instacart Market Basket Analysis](https://www.kaggle.com/competitions/instacart-market-basket-analysis/data). Accept the dataset terms and extract nested <code>.csv.zip</code> archives if necessary.

Place these **six nonempty, uncompressed CSVs** directly under <code>data/instacart/</code> at repository root:

~~~text
aisles.csv
departments.csv
orders.csv
products.csv
order_products__prior.csv
order_products__train.csv
~~~

Do not include <code>sample_submission.csv</code> in the upload. Do not commit any raw data to Git.

From the repository root:

~~~bash
bash infrastructure/cluster/upload_data.sh
~~~

The uploader works on macOS, Linux, and Windows/WSL2 by using Python to determine local file sizes. It streams each file into HDFS without requiring access to a Mac-only or Windows-only container-mounted data path. Files are verified by byte size and left in HDFS under <code>/cp422/raw</code>.

Check uploaded files:

~~~bash
docker exec spark-master /home/myuser/hadoop/bin/hdfs dfs -ls /cp422/raw
~~~

The upload script skips an already-completed file **only if its size matches**. Retain the original CSVs in case the HDFS development data must be rebuilt.

## 5. Run the integrated notebook

Open http://127.0.0.1:8888/lab and then <code>E-Commerce-Basket-Recommender/notebook/CP422_MarketBasket.ipynb</code>. Select the **Docker-hosted Python kernel**. Do not run it in an unrelated local VS Code kernel.

For a **fresh HDFS environment** with only the raw CSVs uploaded, set the following switches in their corresponding notebook cells:

~~~python
RUN_ETL = True
RUN_FP_TRAINING = True
RUN_M5_EVALUATION = True
RUN_M4_HADOOP = True
~~~

Run the first Spark/YARN initialization cell and verify <code>spark.range(1000).count() == 1000</code> before running the remaining cells in order.

The workload is substantial. In Module 4, the notebook intentionally **stops Spark, runs real Hadoop Streaming jobs on YARN, then restarts Spark** because the one-worker cluster cannot accommodate both sets of containers simultaneously. This is expected.

Only change rebuild switches to <code>False</code> for a subsequent fast demonstration **when matching ETL Parquet, trained model, and MapReduce benchmarks already exist in HDFS**. See the [notebook README](../notebook/README.md).

## 6. Run the 70 regression tests

The Docker image includes <code>pytest</code>. From the host terminal:

~~~bash
docker exec spark-master bash -lc 'cd /home/myuser/myfiles/E-Commerce-Basket-Recommender && python -m pytest tests/ -q'
~~~

**Reference result on original Windows/WSL2 cluster:** <code>70 passed</code>. The same result is expected on a functioning fresh environment, but must be demonstrated by actually running the suite.

Tests cover ETL (14), FP-Growth (11), MapReduce (29), and recommender (16). They are **not** a replacement for the actual raw-data notebook and Hadoop/YARN job checks.

## 7. Safely stop and restart

From the repository root:

~~~bash
cd infrastructure/cluster
docker compose stop
docker compose start
~~~

Stopping preserves the existing containers; starting them resumes the same containers. Run <code>bash healthcheck.sh</code> after restart.

**Do not use <code>docker compose down</code>, <code>docker compose down -v</code>, or volume-pruning commands for routine shutdown.** The worker has no dedicated persistent volume for HDFS DataNode blocks. Deleting/recreating that worker can lose HDFS data even if the master volume survives.

## 8. Troubleshooting without deleting data

- **Docker daemon not running:** Open Docker Desktop; rerun <code>docker info</code>.
- **Installer refuses existing containers:** Inspect <code>docker ps -a</code>. Do not delete a previously used cluster merely to pass installation.
- **Mac SHA-512 password generation fails:** Check Docker Desktop and Alpine image download; the script uses Docker as the fallback when macOS LibreSSL lacks <code>passwd -6</code>.
- **Image build/architecture error on Apple Silicon:** Inspect the exact failure; the Ubuntu 24.04 base supports arm64, but dependency behavior and the full project still require testing. Do not silently force Intel emulation.
- **HDFS or YARN not ready:** Inspect <code>docker logs --tail 100 spark-master</code>, <code>docker logs --tail 100 spark-worker-1</code>, and rerun the health check once services have started.
- **Spark tests fail with `SafeModeException` (`/user/myuser/sparkLogs`):** Spark event logging requires writable HDFS. Check the NameNode and reported DataNodes using `docker exec spark-master /home/myuser/hadoop/bin/hdfs dfsadmin -report` and `docker exec spark-master /home/myuser/hadoop/bin/hdfs dfsadmin -safemode get`; also inspect `docker logs --tail 100 spark-worker-1`. If blocks are missing or the DataNode is not reporting, **do not** force safe mode off, format HDFS, prune volumes, or recreate the worker—first restore the original DataNode and its storage. Re-run tests only after HDFS exits safe mode with the expected blocks.
- **Not enough memory or disk:** Check Docker Desktop's resource settings and available host storage. Avoid deleting volumes containing HDFS data.
- **Jupyter returns connection refused:** Verify the master container and the Jupyter process are running before changing ports.
- **Module import errors:** Check that the Jupyter kernel is the one running inside Docker and uses the mounted repository.
- **No HDFS input:** Use <code>docker exec spark-master /home/myuser/hadoop/bin/hdfs dfs -ls /cp422/raw</code> and repeat the data-upload step if the CSVs are missing.

Useful host diagnostics:

~~~bash
git status -sb
docker ps -a
docker logs --tail 100 spark-master
docker logs --tail 100 spark-worker-1
bash infrastructure/cluster/healthcheck.sh
~~~

When asking an AI assistant for help, paste the **exact command, full error, host OS/chip, completed setup steps, and relevant logs**. Ask for one non-destructive diagnostic step at a time. Never share passwords, tokens, or the contents of <code>.password</code>.

## 9. Attribution and test status

Cluster setup adapted from [cmdviegas/hadoop-spark](https://github.com/cmdviegas/hadoop-spark); applicable upstream licenses remain in <code>cluster/LICENSE</code> and <code>cluster/LICENSE.apache</code>. This is a development cluster for academic reproduction, **not** a production-secured Hadoop installation. Published web UI ports are bound to localhost and **Jupyter authentication is disabled**; do not make them publicly reachable.

**Verified:** Windows/WSL2 development environment, 70 tests, project model outputs, full-data Hadoop jobs, and saved-artifact notebook execution. **Pending:** independent clean-device installation on macOS/another host and a complete raw-data notebook rebuild there. The team-written academic report is separate from this technical guide.
