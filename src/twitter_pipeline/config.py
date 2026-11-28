"""
Runtime configuration. The SAME transformation code runs in two environments;
only paths and table format differ:

  local      : PySpark on your laptop, reading raw JSON from HDFS (or local disk),
               writing Parquet.
  databricks : reading the landing Volume, writing Delta tables in Unity Catalog.
"""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class PipelineConfig:
    raw_path: str                 # where raw JSON lives (hdfs://..., /Volumes/..., or a folder)
    lake_path: str | None         # base folder for bronze/silver/gold files (local mode)
    catalog_schema: str | None    # e.g. "workspace.twitter" (Databricks mode -> managed tables)
    table_format: str = "parquet"  # "parquet" locally, "delta" on Databricks
    max_corrupt_ratio: float = 0.05  # fail the run if more than 5% of lines are garbage

    def location(self, layer: str, name: str) -> str:
        """Return a table name (Databricks) or a path (local) for layer/name."""
        if self.catalog_schema:
            return f"{self.catalog_schema}.{layer}_{name}"
        return f"{self.lake_path.rstrip('/')}/{layer}/{name}"

    @property
    def uses_tables(self) -> bool:
        return self.catalog_schema is not None

    @classmethod
    def local(cls, raw_path: str | None = None, lake_path: str | None = None) -> "PipelineConfig":
        return cls(
            raw_path=raw_path or os.getenv("RAW_PATH", "data/raw/tweets"),
            lake_path=lake_path or os.getenv("LAKE_PATH", "data/lake"),
            catalog_schema=None,
            table_format="parquet",
        )

    @classmethod
    def databricks(cls, catalog: str = "workspace", schema: str = "twitter",
                   raw_path: str | None = None) -> "PipelineConfig":
        return cls(
            raw_path=raw_path or f"/Volumes/{catalog}/{schema}/landing/raw",
            lake_path=None,
            catalog_schema=f"{catalog}.{schema}",
            table_format="delta",
        )
