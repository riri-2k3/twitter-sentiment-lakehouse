# PySpark concepts, mapped to the code

| Concept | What to understand | Where it appears |
|---|---|---|
| Lazy evaluation | Transformations build a plan; nothing runs until an **action** (`write`, `count`, `collect`) | everywhere — note `cache()` in `pipeline.run_gold` |
| Explicit schema / `StructType` | Avoids inference scan; enforces types | `schemas.py` |
| Read modes | `PERMISSIVE` (keep + `_corrupt_record`), `DROPMALFORMED`, `FAILFAST` | `bronze.read_raw` |
| Partition discovery | `dt=/hour=` folders → columns; `basePath` option | `bronze.read_raw` |
| Hidden `_metadata` column | Source file path for lineage (replaces `input_file_name()`) | `bronze.to_bronze` |
| Nested data | `col("user.screen_name")`, `explode`, higher-order `transform` on arrays | `silver.flatten`, `gold.*` |
| Window functions | `row_number` (dedupe, ranking), `dense_rank`, `lag` (growth) | `silver.deduplicate`, `gold.trending_hashtags` |
| Joins | `left_anti` to remove deletes; `broadcast()` hint for the small side → no shuffle | `silver.to_silver` |
| UDFs | Python UDF vs **pandas UDF** (Arrow, vectorised); prefer built-ins when possible | `sentiment.py` |
| Shuffle partitions | `spark.sql.shuffle.partitions` = 200 by default; too many for small data | `jobs/run_pipeline.py` |
| AQE | Adaptive Query Execution coalesces partitions, handles skew at runtime | `jobs/run_pipeline.py` |
| Partitioned writes | `partitionBy("event_date")` → directory per day; `dynamic` overwrite mode | `io.write` |
| Time zones | Session TZ pinned to UTC; Python `datetime` ↔ Spark conversions use the *local* TZ | tests, `bigquery_loader` |

## Exercises (do these yourself — this is where the learning happens)
1. Run `silver.to_silver(br).explain("formatted")`. Find the `BroadcastHashJoin`, the `Window`, and the `ArrowEvalPython` node. Remove `F.broadcast` — what changes?
2. Rewrite `vader_compound` as a plain `@udf` and time both on the full dataset (Spark UI → SQL tab).
3. Open the Spark UI (http://localhost:4040 while a job runs). For the silver stage, find which stage shuffles most data and why.
4. Change `deduplicate` to use `dropDuplicates(["tweet_id"])`. Which test fails, and why is that approach wrong here?
5. Add a gold table: **mention network** — top (author → mentioned user) pairs per day.
6. Make silver incremental: process only new `dt` partitions and `MERGE` into the silver Delta table.
