#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$ROOT/../.." && pwd)"

cd "$ROOT"

echo "=== CP422 Infrastructure Preflight ==="

# 1. Check host dependencies
for cmd in bash docker python3 openssl; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
        echo "[FAIL] Missing dependency: $cmd"
        exit 1
    fi
    echo "[OK] $cmd available"
done

# 2. Check Docker engine and Compose
if ! docker info >/dev/null 2>&1; then
    echo "[FAIL] Docker engine is not running"
    exit 1
fi

if ! docker compose version >/dev/null 2>&1; then
    echo "[FAIL] Docker Compose is unavailable"
    exit 1
fi

echo "[OK] Docker engine and Compose available"

# 3. Check local configuration
for file in .env .password .env.example Dockerfile docker-compose.yml; do
    if [ ! -s "$file" ]; then
        echo "[FAIL] Missing or empty: $file"
        exit 1
    fi
    echo "[OK] $file exists"
done

if ! grep -q '^\$6\$' .password; then
    echo "[FAIL] Invalid password hash format"
    exit 1
fi

echo "[OK] Password hash format"

# 4. Check project and infrastructure files
for file in \
    "$REPO/notebook/CP422_MarketBasket.ipynb" \
    "$REPO/modules/etl.py" \
    "$REPO/modules/fpgrowth.py" \
    "$REPO/modules/member4_mapreduce_module.py" \
    "$REPO/modules/member5_recommender.py" \
    config_files/hadoop/core-site.xml \
    config_files/hadoop/hdfs-site.xml \
    config_files/hadoop/yarn-site.xml \
    config_files/hadoop/mapred-site.xml \
    config_files/hadoop/hadoop-env.sh \
    config_files/hadoop/yarn-env.sh \
    config_files/spark/spark-defaults.conf \
    config_files/spark/spark-env.sh \
    config_files/system/.bash_common \
    config_files/system/ssh_config \
    config_files/jupyterlab/overrides.json; do

    if [ ! -f "$file" ]; then
        echo "[FAIL] Missing: $file"
        exit 1
    fi
done

echo "[OK] All required project and configuration files"

# 5. Check shell scripts
for script in script_files/*.sh setup.sh preflight.sh; do
    bash -n "$script"
done

echo "[OK] Shell syntax"

# 6. Validate generated Docker Compose
docker compose config --quiet
echo "[OK] Docker Compose configuration"

# 7. Warn about potential conflict with an existing cluster
running="$(docker ps --format '{{.Names}}' | \
    grep -E '^spark-(master|worker-1)$' || true)"

if [ -n "$running" ]; then
    echo "[WARN] Existing spark cluster detected:"
    echo "$running"
    echo "[WARN] Do not start a second cluster with the same names and ports."
else
    echo "[OK] No conflicting spark containers running"
fi

echo
echo "=== PREFLIGHT PASSED ==="
echo "This verifies configuration only; cluster execution is not yet tested."
