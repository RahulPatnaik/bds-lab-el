#!/usr/bin/env python3.12
"""
DistCF-SOFA — Stage 2: Propensity score estimation (Spark MLlib).

For each of three treatment-assignment variables we fit an independent
logistic regression:

    vaso_binary         : 1 if norepinephrine > 0 in the current hour
    fluid_quartile_hi   : 1 if hourly fluid volume is in the top quartile
    antibiotic_early    : 1 if first recorded vasopressor+antibiotic started
                          within 3 hours of sepsis_onset (proxy for "early")

Features (lagged one hour — the state the clinician *saw* before prescribing):
    age, gender_enc, sofa_total_lag, map_lag, creatinine_lag, urine_lag,
    hr_lag, resp_lag, gcs_lag, platelets_lag

Propensity scores are clipped to [0.01, 0.99] to stabilise inverse-propensity
weighting (IPTW) downstream — unclipped weights can explode to 100+ when the
model is confident, which blows up variance in Stage 3's counterfactual
simulation.
"""
from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml import Pipeline

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from utils import hdfs_io

CONFIG = {
    "app_name":    "DistCF-SOFA/Stage2",
    "clip_lo":     0.01,
    "clip_hi":     0.99,
    "max_iter":    50,
    "reg_param":   0.01,      # L2 penalty — modest, to avoid overfit on small cohort
}

# ---- features the clinician "saw" when deciding -------------------------
FEATURES = [
    "age", "gender_enc",
    "sofa_total_lag", "map_lag", "creatinine_lag", "urine_lag",
    "hr_lag", "resp_lag", "gcs_lag", "platelets_lag",
]


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(CONFIG["app_name"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def add_lagged_features(df):
    """
    Shift the state columns one hour back so the feature set represents
    the INFORMATION AVAILABLE BEFORE the treatment decision. This is the
    standard causal-inference framing — otherwise you'd be "predicting" the
    treatment from post-treatment state (peek-through bias).
    """
    win = Window.partitionBy("stay_id").orderBy("chart_hour")
    lag_map = {
        "sofa_total_lag":  "sofa_total",
        "map_lag":         "map",
        "creatinine_lag":  "creatinine",
        "urine_lag":       "urine_output",
        "hr_lag":          "heart_rate",
        "resp_lag":        "resp_rate",
        "gcs_lag":         "gcs",
        "platelets_lag":   "platelets",
    }
    for lag_col, src_col in lag_map.items():
        df = df.withColumn(lag_col, F.lag(F.col(src_col), 1).over(win))
    return df


def fit_propensity(df_train, label_col: str, name: str):
    """
    Fit one LR on the given binary label and return (pipeline_model, auc).
    Gender is string-indexed (M/F → 0/1), numeric features are assembled
    into a single `features` vector column Spark ML requires.
    """
    # drop rows where any RAW feature is null (first hour of every stay,
    # or stays that never produced a lab value). `gender_enc` is created
    # by the pipeline's StringIndexer, so exclude it from dropna.
    raw_required = [c for c in FEATURES if c != "gender_enc"] + ["gender", label_col]
    df = df_train.dropna(subset=raw_required)

    indexer   = StringIndexer(inputCol="gender", outputCol="gender_enc", handleInvalid="keep")
    assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")
    lr        = LogisticRegression(
        featuresCol="features", labelCol=label_col,
        maxIter=CONFIG["max_iter"], regParam=CONFIG["reg_param"],
        family="binomial",
    )

    pipeline = Pipeline(stages=[indexer, assembler, lr])
    model    = pipeline.fit(df)

    # Evaluate on training data (no holdout — this is propensity fitting,
    # not prediction; we want the model to fit the assignment process well).
    preds = model.transform(df)
    auc   = BinaryClassificationEvaluator(
        labelCol=label_col, rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    ).evaluate(preds)
    print(f"  [{name}] AUC-ROC = {auc:.4f}  (n={df.count():,})")
    return model, auc


def score_and_clip(df, model, out_col: str):
    """
    Apply the trained LR, pull out P(Y=1) as a double via a tiny UDF, then
    clip to [0.01, 0.99]. We drop the dense `features` / `probability`
    vectors before writing Parquet (Parquet can store vectors but they are
    awkward to read from non-Spark consumers).
    """
    from pyspark.ml.functions import vector_to_array
    scored = (
        model.transform(df)
        .withColumn("p1", vector_to_array("probability")[1])
        .withColumn(out_col, F.least(F.greatest(F.col("p1"), F.lit(CONFIG["clip_lo"])),
                                      F.lit(CONFIG["clip_hi"])))
        .drop("features", "probability", "rawPrediction", "prediction", "p1", "gender_enc")
    )
    return scored


def main():
    paths = hdfs_io.paths()
    spark = build_spark()
    try:
        # ---- 1. load SOFA parquet from Stage 1 -------------------------
        print(f"[1/4] Reading SOFA parquet from {paths['sofa']}")
        sofa = spark.read.parquet(paths["sofa"])

        # ---- 2. build treatment-assignment labels ----------------------
        print("[2/4] Building treatment-assignment labels")
        # vasopressor binary: any norepinephrine in this hour
        sofa = sofa.withColumn(
            "vaso_binary",
            (F.coalesce(F.col("norepi"), F.lit(0.0)) > 0).cast("int"),
        )

        # Compute 75th-percentile fluid *among non-zero hours* — most hours
        # have no fluid bolus, so the global q75 is 0 which makes the label
        # degenerate. We use the 75th-%ile of the actually-dosed distribution.
        non_zero = sofa.filter(F.col("fluid_ml") > 0)
        if non_zero.count() > 0:
            q75 = non_zero.approxQuantile("fluid_ml", [0.75], 0.01)[0]
        else:
            q75 = 0.0
        print(f"    fluid q75 threshold (nonzero hours) = {q75:.1f} mL/h")
        sofa = sofa.withColumn(
            "fluid_hi",
            (F.coalesce(F.col("fluid_ml"), F.lit(0.0)) >= F.lit(max(q75, 1.0))).cast("int"),
        )

        # antibiotic early: proxy — vasopressor within 3 h of sepsis_onset.
        # We don't have an antibiotic channel in the synthetic schema, so we
        # use norepinephrine start-time as a close surrogate (real pipeline
        # would use prescriptions.starttime joined against sepsis3.suspected_infection_time).
        onset_win = Window.partitionBy("stay_id").orderBy("chart_hour")
        sofa = sofa.withColumn(
            "hours_since_onset",
            F.sum(F.col("sepsis_onset")).over(
                onset_win.rowsBetween(Window.unboundedPreceding, 0)),
        ).withColumn(
            "antibiotic_early",
            ((F.col("hours_since_onset") > 0) &
             (F.col("hours_since_onset") <= 3) &
             (F.col("vaso_binary") == 1)).cast("int"),
        )

        # ---- 3. add lag features --------------------------------------
        print("[3/4] Computing lag features and fitting propensity models")
        sofa = add_lagged_features(sofa)

        models = {}
        for label in ("vaso_binary", "fluid_hi", "antibiotic_early"):
            model, auc = fit_propensity(sofa, label, label)
            models[label] = (model, auc)

        # ---- 4. score everyone, clip, write ---------------------------
        print(f"[4/4] Scoring + clipping propensities, writing {paths['propensity']}")
        raw_required = [c for c in FEATURES if c != "gender_enc"] + ["gender"]
        scored = sofa.dropna(subset=raw_required)
        for label, (model, _) in models.items():
            out_col = f"p_{label}"
            scored  = score_and_clip(scored, model, out_col)

        # IPTW per treatment = 1 / p (if taken) or 1 / (1-p) (if not).
        # Stage 3 multiplies these hour-by-hour.
        for label in models:
            scored = scored.withColumn(
                f"iptw_{label}",
                F.when(F.col(label) == 1, 1.0 / F.col(f"p_{label}"))
                 .otherwise(1.0 / (1.0 - F.col(f"p_{label}")))
            )

        hdfs_io.print_summary(scored, "Stage2 Propensity")
        hdfs_io.write_parquet(scored, paths["propensity"], partition_by=["icu_type"])

        # ---- summary --------------------------------------------------
        print("\n=== Stage 2 summary ===")
        for label, (_, auc) in models.items():
            print(f"  AUC[{label:18}] = {auc:.4f}")

        print("\n  IPTW-weight distribution (percentiles):")
        w_cols = [f"iptw_{l}" for l in models]
        qs = scored.approxQuantile(w_cols, [0.5, 0.9, 0.99], 0.01)
        for col, q in zip(w_cols, qs):
            print(f"    {col:26}  p50={q[0]:.2f}  p90={q[1]:.2f}  p99={q[2]:.2f}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
