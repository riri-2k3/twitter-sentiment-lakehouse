# Databricks in this project

## Setup (Free Edition)
1. Sign up for **Databricks Free Edition** (serverless-only, free, non-commercial; replaced Community Edition in 2025).
2. *Workspace → Create → Git folder* → paste this repo's URL. Notebooks import `src/` from the Git folder.
3. Run `00_setup` → `01` → `02` → `03` (→ `04` once BigQuery is set up).

## Concepts to learn, in order
| Concept | What it is | Where |
|---|---|---|
| Workspace, notebooks, serverless compute | Notebook cells run on managed Spark; `spark`, `dbutils`, `display` are pre-defined | all notebooks |
| `%pip`, `%sql`, `%md` magics | Per-notebook libraries, SQL cells, docs | all notebooks |
| Widgets | Notebook parameters; become job parameters | `dbutils.widgets.*` |
| Unity Catalog | `catalog.schema.table` namespace + permissions + lineage | `00_setup` |
| Volumes | Governed folders for non-tabular files (our raw JSON) | `/Volumes/workspace/twitter/landing` |
| Delta Lake | Parquet + transaction log → ACID writes, schema enforcement, **time travel** | `DESCRIBE HISTORY` in `01` |
| `OPTIMIZE` / `ZORDER` | Compact small files; co-locate rows for data skipping | `02` |
| Jobs (Lakeflow Jobs) | Multi-task DAG, retries, schedules | `databricks.yml` |
| Asset Bundles | Jobs defined as code in Git, deployed with the CLI | `databricks.yml` |
| Secrets | Store credentials outside code: `dbutils.secrets.get` | `04` |

## Delta Lake things to try in a SQL cell
```sql
DESCRIBE HISTORY workspace.twitter.silver_tweets;
SELECT COUNT(*) FROM workspace.twitter.silver_tweets VERSION AS OF 0;
DESCRIBE DETAIL workspace.twitter.silver_tweets;           -- numFiles, sizeInBytes
RESTORE TABLE workspace.twitter.gold_daily_summary TO VERSION AS OF 0;
```

## Deploy as a job (CLI)
```bash
pip install databricks-cli   # or: brew install databricks
databricks auth login --host https://<your-workspace>.cloud.databricks.com
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run twitter_pipeline -t dev
```

## Free Edition limits that affect this project
- Serverless only (no custom clusters) → no Spark BigQuery connector JAR; we use the Python client instead.
- Outbound internet limited to trusted domains unless you verify with LinkedIn → may block `googleapis.com` in notebook 04.
- Small compute quota; a 3-day dataset is well within it.
