#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

echo "=== CP422 Portable Cluster Installer ==="

# 1. Check required host commands.
for cmd in docker python3 openssl; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
        echo "[ERROR] Missing dependency: $cmd" >&2
        exit 1
    fi
done

if ! docker info >/dev/null 2>&1; then
    echo "[ERROR] Docker engine is not running" >&2
    exit 1
fi

# 2. Create local configuration and credentials.
bash setup.sh

# Load environment settings for initialization.
set -a
source .env
set +a

if [[ "${STACK_NAME:-}" != "spark" ]]; then
    echo "[ERROR] STACK_NAME must be spark for this cluster" >&2
    exit 1
fi

if ! [[ "${NUM_WORKER_NODES:-}" =~ ^[1-9][0-9]*$ ]]; then
    echo "[ERROR] NUM_WORKER_NODES must be a positive integer" >&2
    exit 1
fi

# This installation was validated with one worker.
if [[ "$NUM_WORKER_NODES" != "1" ]]; then
    echo "[ERROR] This project requires NUM_WORKER_NODES=1" >&2
    exit 1
fi

# 3. Prevent conflicts with an existing Spark cluster.
if docker ps -a --format '{{.Names}}' |
    grep -Eq '^spark-(master|worker-[0-9]+|init)$'; then
    echo "[ERROR] Existing spark containers detected." >&2
    echo "Use a different device or isolate the old cluster first." >&2
    exit 1
fi

# 4. Generate Docker Compose.
echo "[INFO] Generating Docker Compose..."

DOCKER_COMPOSE_RUN=true \
DOWNLOAD_HADOOP_SPARK=false \
NUM_WORKER_NODES="$NUM_WORKER_NODES" \
sh script_files/init.sh

# 5. Validate the configuration.
bash preflight.sh

# 6. Download official Hadoop/Spark archives.
# The upstream download script verifies SHA-512 checksums.
echo "[INFO] Downloading Hadoop and Spark..."

docker compose run --rm init

# 7. Build Docker image.
echo "[INFO] Building Docker image..."

docker compose build master

# 8. Start worker before master.
echo "[INFO] Starting worker..."

docker compose up -d worker-1

echo "[INFO] Starting master..."

docker compose up -d master

echo
echo "=== Installation commands completed ==="
echo "Check HDFS, YARN and Jupyter readiness before running the notebook."
docker compose ps
