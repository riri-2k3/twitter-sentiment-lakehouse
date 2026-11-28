"""
Lightweight data-quality gates. A pipeline that silently publishes garbage to a BI
dashboard is worse than one that fails loudly. (In production you might use
Great Expectations, Deequ, or Databricks DLT expectations — same idea.)
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class DataQualityError(Exception):
    pass


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str


def check_bronze(bronze: DataFrame, max_corrupt_ratio: float) -> list[CheckResult]:
    counts = {r["record_type"]: r["count"] for r in bronze.groupBy("record_type").count().collect()}
    total = sum(counts.values())
    corrupt = counts.get("corrupt", 0)
    ratio = corrupt / total if total else 1.0
    return [
        CheckResult("bronze_not_empty", total > 0, f"{total} raw records"),
        CheckResult("corrupt_ratio", ratio <= max_corrupt_ratio,
                    f"{corrupt}/{total} = {ratio:.2%} corrupt (limit {max_corrupt_ratio:.0%})"),
    ]


def check_silver(silver: DataFrame) -> list[CheckResult]:
    row = silver.agg(
        F.count("*").alias("rows"),
        F.countDistinct("tweet_id").alias("distinct_ids"),
        F.sum(F.col("tweet_id").isNull().cast("int")).alias("null_ids"),
        F.sum(F.col("created_at").isNull().cast("int")).alias("null_ts"),
        F.sum(((F.col("sentiment_score") < -1) | (F.col("sentiment_score") > 1)).cast("int")).alias("bad_scores"),
        F.sum((F.col("engagement") < 0).cast("int")).alias("neg_engagement"),
    ).first()
    return [
        CheckResult("silver_not_empty", row["rows"] > 0, f"{row['rows']} rows"),
        CheckResult("tweet_id_unique", row["rows"] == row["distinct_ids"],
                    f"{row['rows']} rows vs {row['distinct_ids']} distinct ids"),
        CheckResult("tweet_id_not_null", row["null_ids"] == 0, f"{row['null_ids']} nulls"),
        CheckResult("created_at_parsed", row["null_ts"] == 0, f"{row['null_ts']} unparsed timestamps"),
        CheckResult("sentiment_in_range", (row["bad_scores"] or 0) == 0, f"{row['bad_scores']} out of [-1,1]"),
        CheckResult("engagement_non_negative", (row["neg_engagement"] or 0) == 0, f"{row['neg_engagement']} negative"),
    ]


def enforce(results: list[CheckResult]) -> None:
    for r in results:
        print(f"  [{'PASS' if r.passed else 'FAIL'}] {r.name}: {r.detail}")
    failed = [r.name for r in results if not r.passed]
    if failed:
        raise DataQualityError(f"Data quality checks failed: {failed}")
