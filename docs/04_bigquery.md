# Google BigQuery in this project

## Setup (sandbox — no credit card)
1. Open the BigQuery console → create a project → you're in the **sandbox**
   (10 GB storage, 1 TB queries/month, tables expire after 60 days, no DML/streaming — our loader only uses load jobs, so it's fine).
2. IAM → Service Accounts → create `bq-loader` with roles **BigQuery Data Editor** and **BigQuery Job User** → Keys → JSON.
3. Never commit the key (`.gitignore` covers `*-key.json`). Locally: `export GOOGLE_APPLICATION_CREDENTIALS=...`.
   Databricks: store it as secret `gcp/bq-sa-key`.

## Concepts to learn
| Concept | Why it matters | Where |
|---|---|---|
| Serverless, columnar, pay-per-byte-scanned | `SELECT *` is expensive; select only the columns you need | everywhere |
| Datasets / tables / views | Dataset = schema; views = stable contract for BI | `01_tables.sql`, `02_bi_views.sql` |
| Partitioning | Filter on the partition column → only those days are scanned | `PARTITION BY event_date` |
| Clustering | Sorts data inside partitions by up to 4 columns → more pruning | `CLUSTER BY hashtag` |
| Load jobs vs streaming | Load jobs are free & atomic; streaming costs and isn't in the sandbox | `bigquery_loader.py` |
| Write dispositions | `WRITE_TRUNCATE` (idempotent), `WRITE_APPEND`, `WRITE_EMPTY` | `bigquery_loader.py` |
| `TIMESTAMP` vs `DATETIME` | TIMESTAMP = absolute instant (UTC); DATETIME = no zone. We localise to UTC before loading | `bigquery_loader.py` |
| Window functions, `QUALIFY`, `SAFE_DIVIDE` | Analytics SQL idioms | `02`, `03` SQL files |

## Exercises
1. Run Q4 in `03_analysis_queries.sql` and compare "bytes processed" with and without the partition filter.
2. Build a Looker Studio dashboard on `v_hashtag_daily` + `v_negative_spikes` (free; *Add data → BigQuery*).
3. Rewrite `v_negative_spikes` as a scheduled query that writes alerts to a table.
4. `bq` CLI: `bq ls twitter_analytics`, `bq show --format=prettyjson twitter_analytics.trending_hashtags`.
