"""
Thin wrappers over Spark's read/write that keep HDFS paths consistent
and printable. The pipeline ONLY talks to HDFS between stages — local
filesystem writes are never used for inter-stage data.
"""
from __future__ import annotations

import os
HDFS_ROOT = os.getenv("HDFS_ROOT", "hdfs://localhost:9000/sepsis")

def paths():
    """Return a dict of the canonical paths used by every stage."""
    return {
        "raw_cohort":     f"{HDFS_ROOT}/raw/sepsis_cohort.csv",
        "raw_vitals":     f"{HDFS_ROOT}/raw/hourly_vitals.csv",
        "raw_treatments": f"{HDFS_ROOT}/raw/treatments.csv",
        "sofa":           f"{HDFS_ROOT}/sofa",
        "propensity":     f"{HDFS_ROOT}/propensity",
        "cf_outcomes":    f"{HDFS_ROOT}/cf_outcomes",
        "policy":         f"{HDFS_ROOT}/policy",
        "results":        f"{HDFS_ROOT}/results",
    }


def read_csv(spark, path: str, schema=None):
    """Read a header-ful CSV with type inference (or explicit schema)."""
    reader = spark.read.option("header", "true")
    if schema is not None:
        return reader.schema(schema).csv(path)
    return reader.option("inferSchema", "true").csv(path)


def read_parquet(spark, path: str):
    """Read a Parquet file."""
    return spark.read.parquet(path)


def write_parquet(df, path: str, partition_by=None, mode: str = "overwrite"):
    """Write Parquet with optional partition columns and Snappy compression."""
    writer = df.write.mode(mode).option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(path)


def print_summary(df, name: str, n_sample: int = 5):
    """Standardised stage-output summary — row count, schema, sample."""
    n = df.count()
    print(f"\n----- {name} summary -----")
    print(f"  rows : {n:,}")
    print(f"  cols : {len(df.columns)}")
    print(f"  schema:")
    df.printSchema()
    print(f"  sample ({n_sample} rows):")
    df.show(n_sample, truncate=False)
    return n
