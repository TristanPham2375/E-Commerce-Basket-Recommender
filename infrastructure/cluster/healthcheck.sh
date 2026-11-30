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

# HDFS may report a live DataNode but still refuse Spark event-log writes.
# Do not force safe mode off: missing HDFS blocks must be recovered first.
if ! safe_mode="$(
    docker exec "$MASTER" /home/myuser/hadoop/bin/hdfs dfsadmin -safemode get
)"; then
    echo "[FAIL] Could not query HDFS safe-mode status"
    exit 1
fi

if ! grep -Fq "Safe mode is OFF" <<< "$safe_mode"; then
    echo "[FAIL] HDFS is still in safe mode: $safe_mode"
    echo "Check HDFS blocks / live DataNode: docker exec $MASTER /home/myuser/hadoop/bin/hdfs dfsadmin -report"
    echo "Check worker logs: docker logs --tail 100 $WORKER"
    echo "Do not reformat HDFS or delete containers to bypass this."
    exit 1
fi

echo "[OK] HDFS safe mode is OFF (Spark can create event logs)"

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
