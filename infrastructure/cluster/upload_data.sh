#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$ROOT/../.." && pwd)"

DATA_DIR="${1:-$REPO/data/instacart}"
HDFS_DIR="/cp422/raw"
CONTAINER="spark-master"

FILES=(
    "aisles.csv"
    "departments.csv"
    "orders.csv"
    "products.csv"
    "order_products__prior.csv"
    "order_products__train.csv"
)

echo "=== CP422 Instacart HDFS Upload ==="
echo "Dataset directory: $DATA_DIR"

# 1. Verify that all six CSVs exist and are nonempty.
for filename in "${FILES[@]}"; do
    path="$DATA_DIR/$filename"

    if [[ ! -s "$path" ]]; then
        echo "[ERROR] Missing or empty dataset file: $path" >&2
        exit 1
    fi

    echo "[OK] $filename"
done

# 2. Verify the Hadoop master is running.
if ! docker ps --format '{{.Names}}' | grep -Fxq "$CONTAINER"; then
    echo "[ERROR] Container $CONTAINER is not running" >&2
    exit 1
fi

# 3. Verify HDFS is accessible.
if ! docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -ls / >/dev/null; then
    echo "[ERROR] Cannot access HDFS" >&2
    exit 1
fi

docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -mkdir -p "$HDFS_DIR"

# 4. Upload through Docker stdin without requiring a host volume mount.
for filename in "${FILES[@]}"; do
    local_file="$DATA_DIR/$filename"
    target="$HDFS_DIR/$filename"
    temporary="$HDFS_DIR/.${filename}.uploading"

    local_size="$(python3 -c 'import os, sys; print(os.path.getsize(sys.argv[1]))' "$local_file")"

    # Avoid re-uploading previously completed datasets.
    if docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -test -e "$target"; then
        remote_size="$(
            docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -stat '%b' "$target"
        )"

        if [[ "$local_size" != "$remote_size" ]]; then
            echo "[ERROR] Existing HDFS file has a different size: $filename" >&2
            exit 1
        fi

        echo "[SKIP] $filename already exists with matching size"
        continue
    fi

    echo "[UPLOAD] $filename"

    # Remove any incomplete upload left by a previous interrupted run.
    docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -rm -f "$temporary" >/dev/null

    if ! docker exec -i "$CONTAINER" \
        /home/myuser/hadoop/bin/hdfs dfs -put - "$temporary" < "$local_file"; then
        docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -rm -f "$temporary" || true
        echo "[ERROR] Upload failed: $filename" >&2
        exit 1
    fi

    uploaded_size="$(
        docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -stat '%b' "$temporary"
    )"

    if [[ "$local_size" != "$uploaded_size" ]]; then
        docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -rm -f "$temporary" || true
        echo "[ERROR] File size verification failed: $filename" >&2
        exit 1
    fi

    docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -mv "$temporary" "$target"

    echo "[OK] Uploaded and size-verified: $filename"
done

# 5. Display final HDFS contents.
echo
echo "=== Final HDFS Dataset ==="
docker exec "$CONTAINER" /home/myuser/hadoop/bin/hdfs dfs -ls "$HDFS_DIR"

echo
echo "=== DATASET UPLOAD COMPLETE ==="
