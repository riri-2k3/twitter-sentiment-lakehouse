#!/usr/bin/env bash
# Bridge on-prem HDFS -> cloud landing zone that Databricks can read.
#
# Real-world equivalent: `hadoop distcp hdfs://nn:8020/landing s3a://bucket/landing`
# (or abfs:// / gs://) scheduled nightly, or Databricks reading HDFS directly over a
# VPN/Direct Connect. A laptop Docker cluster isn't reachable from Databricks' cloud,
# so we do the same thing in two hops:
#   1) hdfs dfs -get   (HDFS -> local staging)
#   2) databricks fs cp (local staging -> Unity Catalog Volume)
#
# Prereqs: Databricks CLI configured (`databricks auth login --host <workspace-url>`),
#          and the volume created (notebook 00_setup does this).
#
# Usage: scripts/export_hdfs_to_databricks.sh [hdfs_dir] [volume_path]
set -euo pipefail

HDFS_DIR="${1:-/landing/twitter/raw}"
VOLUME="${2:-dbfs:/Volumes/workspace/twitter/landing/raw}"
STAGE="data/export_staging"

rm -rf "$STAGE" && mkdir -p "$STAGE"
echo ">> Pulling $HDFS_DIR out of HDFS"
docker exec namenode bash -c "rm -rf /data/export_staging && mkdir -p /data/export_staging && hdfs dfs -get $HDFS_DIR/* /data/export_staging/"

echo ">> Verifying file counts match"
hdfs_files=$(docker exec namenode hdfs dfs -count "$HDFS_DIR" | awk '{print $2}')
local_files=$(find "$STAGE" -type f -name '*.json' | wc -l | tr -d ' ')
echo "   HDFS files: $hdfs_files | staged files: $local_files"
[ "$hdfs_files" = "$local_files" ] || { echo "!! count mismatch, aborting"; exit 1; }

echo ">> Uploading to $VOLUME"
databricks fs cp -r --overwrite "$STAGE" "$VOLUME"
echo ">> Done."
