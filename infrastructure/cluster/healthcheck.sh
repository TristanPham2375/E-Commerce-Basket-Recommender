#!/usr/bin/env bash
set -euo pipefail

MASTER="spark-master"
WORKER="spark-worker-1"

echo "=== CP422 Cluster Health Check ==="

# 1. Verify Docker containers.
for container in "$MASTER" "$WORKER"; do
    state="$(docker inspect \
        --format '{{.State.Running}}' "$container" 2>/dev/null || true)"

    if [[ "$state" != "true" ]]; then
        echo "[FAIL] Container not running: $container"
        exit 1
    fi

    echo "[OK] Container running: $container"
done

# 2. Verify HDFS.
if ! hdfs_report="$(
    docker exec "$MASTER" /home/myuser/hadoop/bin/hdfs dfsadmin -report
)"; then
    echo "[FAIL] HDFS report unavailable"
    exit 1
fi

if ! grep -Eq 'Live datanodes \([1-9][0-9]*\)' \
    <<< "$hdfs_report"; then
    echo "[FAIL] No live HDFS DataNodes detected"
    exit 1
fi

docker exec "$MASTER" /home/myuser/hadoop/bin/hdfs dfs -ls / >/dev/null

echo "[OK] HDFS accessible with live DataNode"

# 3. Verify YARN.
if ! yarn_report="$(
    docker exec "$MASTER" /home/myuser/hadoop/bin/yarn node -list -all
)"; then
    echo "[FAIL] YARN NodeManager query failed"
    exit 1
fi

if ! grep -Eq 'RUNNING' <<< "$yarn_report"; then
    echo "[FAIL] No RUNNING YARN worker detected"
    exit 1
fi

echo "[OK] YARN has a RUNNING worker"

# 4. Verify Spark installation.
if ! spark_version="$(
    docker exec "$MASTER" /home/myuser/spark/bin/spark-submit --version 2>&1
)"; then
    echo "[FAIL] Spark version command failed"
    exit 1
fi

if ! grep -Fq 'version 3.5.8' <<< "$spark_version"; then
    echo "[FAIL] Spark 3.5.8 not detected"
    exit 1
fi

echo "[OK] Spark 3.5.8 installed"

# 5. Verify Jupyter HTTP endpoint.
if ! python3 - <<'PY'
from urllib.request import urlopen

with urlopen("http://127.0.0.1:8888/lab", timeout=10) as response:
    if response.status != 200:
        raise RuntimeError(f"Unexpected HTTP status: {response.status}")
PY
then
    echo "[FAIL] Jupyter is not reachable"
    exit 1
fi

echo "[OK] Jupyter Lab reachable"

echo
echo "=== CLUSTER HEALTH CHECK PASSED ==="
echo "Note: This checks service readiness, not end-to-end Spark job execution."
