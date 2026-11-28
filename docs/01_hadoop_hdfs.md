# Hadoop / HDFS in this project

## Mental model
HDFS is a filesystem spread across machines. Files are cut into **blocks** (128 MB default; 32 MB here so you
can see splitting on small data), each block **replicated** (3 by default; 1 here, single node).

| Component | Role | In our Docker setup |
|---|---|---|
| NameNode | Metadata: file tree, which blocks live where. Single point of truth | `namenode` container, UI :9870 |
| DataNode | Stores the actual blocks, heartbeats to NameNode | `datanode` container |
| YARN ResourceManager / NodeManager | Schedules compute (MapReduce/Spark-on-YARN) next to the data | `resourcemanager`, `nodemanager`, UI :8088 |

**Why it matters for Spark:** each HDFS block typically becomes one Spark input partition, and YARN tries to
run the task on the node holding that block (*data locality*: move compute to data, not data to compute).

## Commands to practise (run inside the container: `docker exec -it namenode bash`)
```bash
hdfs dfs -ls -R /landing/twitter/raw | head        # list
hdfs dfs -du -s -h /landing/twitter/raw/*          # size per partition
hdfs dfs -cat /landing/twitter/raw/dt=2026-11-01/hour=14/tweets_000.json | head -2
hdfs dfs -count -h /landing/twitter/raw            # dirs, files, bytes
hdfs fsck /landing/twitter/raw -files -blocks -locations | head -30   # blocks & replicas
hdfs dfsadmin -report                              # cluster capacity, live datanodes
hdfs dfs -setrep -w 1 /landing/twitter/raw         # change replication
```

## Design points used here
- **Hive-style partition directories** (`dt=YYYY-MM-DD/hour=HH`) → Spark's partition discovery turns them into
  columns and can prune whole directories when you filter on `dt`.
- **Small-files problem:** 72 hourly files is fine; 72,000 tiny files would overload NameNode memory (every file is
  metadata in RAM). In production you compact or write larger files. Bronze in Delta + `OPTIMIZE` solves the same on Databricks.
- **On-prem → cloud:** in companies, data moves with `hadoop distcp hdfs://... s3a://...` (parallel copy as a
  MapReduce job) or Databricks reads HDFS over a private network. Our `export_hdfs_to_databricks.sh` is the laptop version.

## Gotcha you'll hit
Spark on your laptop talks to the NameNode fine, then hangs/fails reading data: the NameNode returns the
DataNode's *Docker-internal* hostname. Fix (already configured): `dfs.client.use.datanode.hostname=true` +
`127.0.0.1 datanode` in `/etc/hosts` + port 9866 published.
