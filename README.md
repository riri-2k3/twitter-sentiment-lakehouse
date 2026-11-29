# Twitter Sentiment & Engagement Analytics — HDFS → PySpark/Databricks → BigQuery

A multi-platform batch pipeline that ingests raw Twitter-style JSON logs from **on-prem Hadoop (HDFS)**,
cleans and scores them with **PySpark on Databricks** (Delta Lake, medallion architecture), and serves
sentiment and engagement marts from **Google BigQuery** for BI dashboards.

![ci](https://github.com/riri-2k3/twitter-sentiment-lakehouse/actions/workflows/ci.yml/badge.svg)

```mermaid
flowchart LR
    subgraph ONPREM["On-prem (Docker)"]
        G[generate_tweets.py<br/>raw JSON logs] -->|hdfs dfs -put| H[(HDFS<br/>/landing/twitter/raw<br/>dt=/hour= partitions)]
    end
    H -->|hdfs dfs -get + databricks fs cp<br/>≈ distcp in prod| V[(UC Volume<br/>landing/raw)]
    H -.->|local mode:<br/>Spark reads hdfs:// directly| B
    subgraph DBX["Databricks (PySpark + Delta Lake)"]
        V --> B[Bronze<br/>raw + lineage<br/>corrupt/delete tagged]
        B --> S[Silver<br/>flatten · dedupe · deletes<br/>VADER sentiment · engagement]
        B --> Q[Quarantine / Deletes]
        S --> GD[Gold<br/>5 business aggregates]
    end
    GD -->|load jobs<br/>partitioned + clustered| BQ[(BigQuery<br/>twitter_analytics)]
    BQ --> VW[BI views] --> BI[Looker Studio /<br/>Power BI]
```

## What it does

| Layer | Table | Grain | Answers |
|---|---|---|---|
| Bronze | `bronze_tweets` | 1 row per raw line | "What exactly did we receive, from which file, when?" |
| Silver | `silver_tweets` | 1 row per tweet (deduped, deletes removed) | Ad-hoc analysis; sentiment + engagement per tweet |
| Silver | `silver_quarantine`, `silver_deletes` | malformed lines / delete events | Debugging, compliance |
| Gold | `hashtag_sentiment_hourly` | hashtag × hour | Campaign/crisis monitoring, net sentiment |
| Gold | `daily_summary` | day × language | Daily health of the conversation |
| Gold | `top_influencers` | day × user (top 100) | Who drives engagement, and with what tone |
| Gold | `trending_hashtags` | day × hashtag | Day-over-day growth, volume rank |
| Gold | `engagement_by_time` | weekday × IST hour | Best time to post |

BigQuery adds BI views on top: 3-day rolling sentiment, **negative-spike alerts (z-score)**, share of voice.

## Real-world problems the pipeline handles

The generator deliberately produces dirty data, because real firehose logs are dirty:

| Problem in raw data | How it's handled | Where |
|---|---|---|
| Malformed / truncated JSON lines | `PERMISSIVE` mode → `_corrupt_record` → quarantine table; run **fails if > 5%** corrupt | `bronze.py`, `quality.py` |
| Delete events mixed into the stream | Extracted, then `left_anti` broadcast join removes the tweet **and its retweets** | `silver.py` |
| Same tweet re-delivered with higher counts | `row_number()` window keeps the latest snapshot | `silver.deduplicate` |
| Retweets carry the *original's* like/RT counts | Zeroed on the retweet row to avoid double-counting | `silver.flatten` |
| Twitter timestamp `Sun Nov 01 14:10:27 +0000 2026` | Spark 3+ can't parse `EEE`; strip weekday instead of enabling LEGACY parser | `silver.parse_twitter_ts` |
| Long tweets truncated in `text` | Prefer `extended_tweet.full_text` | `silver.flatten` |
| Non-English tweets | VADER is English-only → labelled `unscored`, not mis-scored | `silver.enrich` |

Sample run (3 days, ~24.7k raw lines): 353 corrupt (1.43%), 348 deletes, 481 duplicate deliveries → **23,130 clean tweets**; all 8 quality gates pass. Bronze→gold finishes in ~25 s on a laptop.

## Tech stack & where each piece is used

| Tech | Used for | Key files |
|---|---|---|
| **Hadoop / HDFS** | On-prem landing zone for raw logs; partitioned directories, block placement, `fsck` | `infra/hadoop/`, `scripts/hdfs_ingest.sh` |
| **PySpark** | All transformations: schema enforcement, nested JSON, windows, pandas UDFs, joins | `src/twitter_pipeline/` |
| **Databricks** | Unity Catalog, Volumes, Delta Lake (history, `OPTIMIZE ZORDER`), multi-task Jobs via Asset Bundles | `databricks/`, `databricks.yml` |
| **BigQuery** | Serving layer: partitioned + clustered tables, BI views, window analytics | `src/twitter_pipeline/bigquery_loader.py`, `bigquery/sql/` |

The same `src/` package runs **locally** (Parquet, reading `hdfs://`) and **on Databricks** (Delta tables) —
only `PipelineConfig` changes. Business logic is unit-tested on a local SparkSession (`tests/`, 14 tests, CI on every push).

## Repo layout

```
├── scripts/generate_tweets.py        # synthetic Twitter v1.1 JSON with dupes / deletes / corrupt lines
├── infra/hadoop/                     # docker-compose single-node Hadoop (HDFS + YARN)
├── scripts/hdfs_ingest.sh            # local -> HDFS, with fsck block report
├── scripts/export_hdfs_to_databricks.sh  # HDFS -> Databricks Volume (distcp stand-in)
├── src/twitter_pipeline/
│   ├── schemas.py   bronze.py   silver.py   sentiment.py   gold.py
│   ├── quality.py   pipeline.py   io.py   config.py   bigquery_loader.py
├── jobs/run_pipeline.py              # local CLI: --stage bronze|silver|gold|all|publish
├── databricks/notebooks/00..04       # notebook per stage (Databricks source format)
├── databricks.yml                    # Asset Bundle -> scheduled 4-task job
├── bigquery/sql/                     # DDL, BI views, analysis queries
├── tests/                            # pytest on local Spark
└── docs/                             # per-technology notes
```

## Quickstart

### 1. Local (no cloud accounts)
```bash
python -m venv .venv && source .venv/bin/activate
make install          # needs Java 17+
make data             # 3 days of synthetic logs -> data/raw/tweets
make run              # bronze -> silver -> gold in data/lake/
make run-ui           # same, but keeps the Spark UI open at http://localhost:4040 until you press Enter
make test
```

### 2. With HDFS (Docker)
```bash
make hdfs-up                           # NameNode UI: http://localhost:9870
make hdfs-ingest                       # data/raw/tweets -> hdfs:///landing/twitter/raw
echo "127.0.0.1 datanode" | sudo tee -a /etc/hosts   # let host Spark reach the datanode
make run-hdfs                          # Spark reads hdfs://localhost:8020/...
```

### 3. Databricks (Free Edition works)
1. Workspace → **Create → Git folder** → this repo URL.
2. Run `databricks/notebooks/00_setup` (creates schema + volume; `generate_here=yes` skips the HDFS hop).
   Or push real HDFS data: `scripts/export_hdfs_to_databricks.sh`.
3. Run notebooks `01` → `03`, or deploy the job: `databricks bundle deploy && databricks bundle run twitter_pipeline`.

### 4. BigQuery
1. Create a GCP project (the free **BigQuery sandbox** is enough — no card; tables expire after 60 days).
2. Service account with *BigQuery Data Editor* + *BigQuery Job User*, JSON key.
3. Either run notebook `04_publish_bigquery` (key stored as Databricks secret `gcp/bq-sa-key`), or locally:
   ```bash
   export GOOGLE_APPLICATION_CREDENTIALS=~/keys/bq.json
   make publish GCP_PROJECT=your-project-id
   ```
4. Run `bigquery/sql/02_bi_views.sql`, then connect Looker Studio to the `v_*` views.

> Databricks Free Edition restricts outbound internet to trusted domains unless you verify with LinkedIn.
> If notebook 04 can't reach `googleapis.com`, verify, or publish from your laptop with `make publish`.

## Design decisions

- **Medallion layers** so any bug in silver/gold can be fixed by replaying bronze — raw HDFS logs may be rotated.
- **Explicit schema** instead of inference: deterministic across runs, no full scan, malformed rows quarantined.
- **pandas UDF (Arrow batches)** for VADER instead of a row-at-a-time UDF; module pickled by value so executors don't need the package installed.
- **Gold → BigQuery via load jobs**, not streaming: gold is small, load jobs are free (and allowed in the sandbox), `WRITE_TRUNCATE` makes re-runs idempotent. For large tables the Spark BigQuery connector is documented in notebook 04.
- **Partition by `event_date`, cluster by the filter column** in BigQuery: BI queries scan only the days/hashtags they need — BigQuery bills per byte scanned.
- **Quality gates fail the run** rather than publishing bad numbers to a dashboard.

## Possible extensions
Structured Streaming with Auto Loader on the landing volume · Delta `MERGE` for incremental silver · transformer-based multilingual sentiment · Looker Studio dashboard · Great Expectations / DLT expectations.

## Note on data
Tweets are synthetic (`scripts/generate_tweets.py`) — the Twitter/X API is paid and tweet dumps can't be redistributed. The generator mirrors the v1.1 JSON structure, so the pipeline would run on real exports with no code changes.
