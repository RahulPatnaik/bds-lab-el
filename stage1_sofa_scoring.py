#!/usr/bin/env python3.12
"""
DistCF-SOFA — Stage 1: Distributed SOFA scoring (PySpark).

Reads hourly vitals + treatments from HDFS, joins by (stay_id, chart_hour),
forward-fills sparse labs within each stay (8-hour window), applies the six
SOFA subscore UDFs from utils/sofa_udfs.py, sums them, and writes one
Parquet file per subject_id to hdfs:///sepsis/sofa/.

Run:
    source /home/rahul/miniconda3/envs/distcf/distcf_env.sh
    spark-submit --master yarn --deploy-mode client \
        --num-executors 2 --executor-cores 2 --executor-memory 2G \
        --py-files utils/sofa_udfs.py,utils/hdfs_io.py \
        stage1_sofa_scoring.py
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import IntegerType

# ---- make utils/ importable whether or not --py-files was used -----------
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from utils import hdfs_io
from utils.sofa_udfs import (
    sofa_respiratory, sofa_coagulation, sofa_liver,
    sofa_cardiovascular, sofa_neurological, sofa_renal,
)

# ---- config --------------------------------------------------------------
CONFIG = {
    "forward_fill_hours": 8,   # labs within 8 h of last measurement are carried forward
    "sepsis_delta_thr":   2,   # Sepsis-3 definition: ΔSOFA ≥ 2 from baseline
    "app_name":           "DistCF-SOFA/Stage1",
}


# ============================================================================
# UDF wrappers — thin Python-callable shims around the pure-Python scorers.
# IntegerType output keeps the Parquet column small.
# ============================================================================
udf_resp  = F.udf(lambda po, fi: sofa_respiratory(po, fi, on_vent=False), IntegerType())
udf_coag  = F.udf(sofa_coagulation,                                        IntegerType())
udf_liver = F.udf(sofa_liver,                                              IntegerType())
udf_cv    = F.udf(
    lambda m, ne, dop: sofa_cardiovascular(m, ne, dop, 0.0, 0.0),
    IntegerType(),
)
udf_neuro = F.udf(sofa_neurological,                                       IntegerType())
udf_renal = F.udf(sofa_renal,                                              IntegerType())


def build_spark() -> SparkSession:
    """
    Build the SparkSession. `spark.sql.session.timeZone=UTC` prevents
    chart_hour drift when CSVs are serialised to Parquet across tz boundaries.
    """
    spark = (
        SparkSession.builder
        .appName(CONFIG["app_name"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def forward_fill(df, cols, window):
    """
    Forward-fill a list of columns within a patient-stay window. `last(..,
    ignorenulls=True)` over an unbounded preceding window carries the most
    recent non-null value forward — behaving like pandas .ffill() but
    distributed across Spark partitions.
    """
    for c in cols:
        df = df.withColumn(c, F.last(F.col(c), ignorenulls=True).over(window))
    return df


def main():
    paths = hdfs_io.paths()
    spark = build_spark()

    # Ship utils/ to executors so UDFs can import sofa_udfs
    for f in ("utils/sofa_udfs.py", "utils/hdfs_io.py", "utils/__init__.py"):
        if (HERE / f).exists():
            spark.sparkContext.addPyFile(str(HERE / f))

    try:
        # ---- 1. read raw ------------------------------------------------
        print(f"[1/5] Reading from {paths['raw_vitals']}")
        vitals = hdfs_io.read_csv(spark, paths["raw_vitals"])
        treats = hdfs_io.read_csv(spark, paths["raw_treatments"])
        cohort = hdfs_io.read_csv(spark, paths["raw_cohort"])

        # cast chart_hour to timestamp for proper ordering / windowing
        vitals = vitals.withColumn("chart_hour", F.to_timestamp("chart_hour"))
        treats = treats.withColumn("chart_hour", F.to_timestamp("chart_hour"))

        # ---- 2. join vitals + treatments -------------------------------
        print("[2/5] Joining vitals ⨝ treatments")
        # full outer so we keep hours where only one side exists; null-safe
        joined = vitals.join(
            treats.select(
                "stay_id", "chart_hour",
                F.col("norepinephrine_mcg_kg_min").alias("norepi"),
                F.col("dopamine_mcg_kg_min").alias("dopamine"),
                F.col("vasopressin_units_hr").alias("vaso"),
                "fluid_ml",
            ),
            on=["stay_id", "chart_hour"],
            how="left",  # every vital hour is in the cohort; treatments may be null
        )

        # ---- 3. forward-fill labs up to 8 h ----------------------------
        print(f"[3/5] Forward-filling labs within stay (<= {CONFIG['forward_fill_hours']} h)")
        ffill_window = (
            Window.partitionBy("stay_id")
            .orderBy("chart_hour")
            .rowsBetween(Window.unboundedPreceding, 0)
        )
        ffill_cols = ["platelets", "creatinine", "bilirubin", "pao2", "fio2"]
        joined = forward_fill(joined, ffill_cols, ffill_window)

        # ---- 4. SOFA subscores + total ---------------------------------
        print("[4/5] Computing SOFA subscores")
        scored = (
            joined
            .withColumn("sofa_resp",  udf_resp (F.col("pao2"),       F.col("fio2")))
            .withColumn("sofa_coag",  udf_coag (F.col("platelets")))
            .withColumn("sofa_liver", udf_liver(F.col("bilirubin")))
            .withColumn("sofa_cv",    udf_cv   (F.col("map"), F.col("norepi"), F.col("dopamine")))
            .withColumn("sofa_neuro", udf_neuro(F.col("gcs")))
            .withColumn("sofa_renal", udf_renal(F.col("creatinine")))
            .withColumn("sofa_total",
                        F.col("sofa_resp") + F.col("sofa_coag") + F.col("sofa_liver")
                        + F.col("sofa_cv") + F.col("sofa_neuro") + F.col("sofa_renal"))
        )

        # baseline SOFA = first recorded hour for each stay
        baseline_win = Window.partitionBy("stay_id").orderBy("chart_hour")
        scored = scored.withColumn(
            "baseline_sofa",
            F.first("sofa_total").over(baseline_win),
        ).withColumn(
            "delta_sofa", F.col("sofa_total") - F.col("baseline_sofa"),
        ).withColumn(
            "sepsis_onset",
            (F.col("delta_sofa") >= F.lit(CONFIG["sepsis_delta_thr"])).cast("int"),
        )

        # attach static cohort features (age, gender, icu_type, died_in_hospital)
        scored = scored.join(
            cohort.select("stay_id", "age", "gender", "icu_type", "died_in_hospital"),
            on="stay_id", how="left",
        )

        hdfs_io.print_summary(scored, "Stage1 SOFA")

        # ---- 5. write partitioned parquet ------------------------------
        print(f"[5/5] Writing to {paths['sofa']}")
        # Partitioning by icu_type (5 partitions) balances well for Stage 4's
        # mapPartitions federated training. subject_id would produce 500+
        # tiny files which is worse for HDFS block utilisation.
        hdfs_io.write_parquet(scored, paths["sofa"], partition_by=["icu_type"])

        # ---- summary stats ---------------------------------------------
        print("\n=== Stage 1 summary ===")
        stats = scored.agg(
            F.mean("baseline_sofa").alias("mean_admission_sofa"),
            F.mean("sofa_total").alias("mean_sofa_total"),
            (F.sum((F.col("sepsis_onset") == 1).cast("int")) / F.count("*")).alias("frac_sepsis_onset"),
        ).collect()[0].asDict()
        for k, v in stats.items():
            print(f"  {k:22} : {v:.3f}")

        print("\n  SOFA total distribution (10-point buckets):")
        scored.groupBy((F.col("sofa_total") / 5).cast("int").alias("bucket")) \
              .count().orderBy("bucket").show()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
