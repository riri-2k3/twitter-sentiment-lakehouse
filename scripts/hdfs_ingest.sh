#!/usr/bin/env bash
# Land generated raw JSON logs into HDFS, preserving dt=/hour= partitions.
#
# Usage: scripts/hdfs_ingest.sh [local_dir_inside_repo] [hdfs_dir]
#   default: data/raw/tweets  ->  /landing/twitter/raw
#
# Runs `hdfs` inside the namenode container (repo's data/ is mounted at /data),
# so you don't need Hadoop installed on your laptop.
set -euo pipefail

LOCAL_DIR="${1:-data/raw/tweets}"
HDFS_DIR="${2:-/landing/twitter/raw}"
CONTAINER_DIR="/data/${LOCAL_DIR#data/}"

hdfs() { docker exec namenode hdfs "$@"; }

echo ">> Creating $HDFS_DIR"
hdfs dfs -mkdir -p "$HDFS_DIR"

echo ">> Uploading $LOCAL_DIR -> $HDFS_DIR (overwriting existing partitions)"
for dt in $(docker exec namenode ls "$CONTAINER_DIR"); do
  hdfs dfs -mkdir -p "$HDFS_DIR/$dt"
  hdfs dfs -put -f "$CONTAINER_DIR/$dt"/* "$HDFS_DIR/$dt/"
done

echo ">> Done. Summary:"
hdfs dfs -count -h "$HDFS_DIR"          # dirs / files / bytes
hdfs dfs -du -s -h "$HDFS_DIR"/*
echo ">> Block report for one file (see how HDFS splits & places blocks):"
first=$(hdfs dfs -ls -R "$HDFS_DIR" | awk '/\.json$/ {print $NF; exit}')
hdfs fsck "$first" -files -blocks -locations | sed -n '1,15p'
