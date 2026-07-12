#!/usr/bin/env python3.12
"""
DistCF-SOFA — Stage 3: Counterfactual trajectory generation.

For each patient we simulate the next 72 hours under 5 candidate treatment
strategies. Each simulation uses a simple linear transition model
(fit once from observed data) plus a policy rule that decides
vasopressor / fluid administration from state. 50 Monte-Carlo rollouts
per (patient, strategy) give us mean + 95 % CI.

Design choice
-------------
The outer loop is distributed via Spark's `mapPartitions`: the driver
broadcasts the fitted transition matrix and strategy definitions, and
each executor processes one partition of patients using NumPy only —
no per-row JVM↔Python overhead. This is significantly faster than UDF
scanning for tight inner loops like forward simulation.
"""
from __future__ import annotations

import sys
import argparse
from pathlib import Path
from dataclasses import dataclass
from typing import Iterator

import numpy as np
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DoubleType,
)

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from utils import hdfs_io
from utils.sofa_udfs import (
    sofa_respiratory, sofa_coagulation, sofa_liver,
    sofa_cardiovascular, sofa_neurological, sofa_renal,
)

CONFIG = {
    "app_name":        "DistCF-SOFA/Stage3",
    "horizon_hours":   72,
    "n_mc_samples":    50,
    "noise_sigma":     0.05,
    "seed":            2026,
}

CF_STRATEGIES = {
    "fluid_restrict_3L": {"fluid_cap_ml": 3000,  "vaso_threshold_map": 65},
    "fluid_restrict_5L": {"fluid_cap_ml": 5000,  "vaso_threshold_map": 65},
    "fluid_liberal":     {"fluid_cap_ml": 99999, "vaso_threshold_map": 65},
    "early_vasopressor": {"fluid_cap_ml": 5000,  "vaso_threshold_map": 70},
    "standard_care":     {"fluid_cap_ml": 5000,  "vaso_threshold_map": 65},
}

# state vector used by the linear transition model
STATE_COLS = ["map", "heart_rate", "resp_rate", "spo2", "gcs",
              "platelets", "creatinine", "bilirubin", "pao2", "fio2",
              "urine_output"]


# ============================================================================
# Linear transition model: next_state = A · state + B · action + noise
# We fit it with vectorised least-squares on observed (state, action, next)
# triplets, once, on the driver. Small model → cheap to broadcast.
# ============================================================================
def fit_transition(driver_df):
    """
    Collect a random sample of 20k hour-to-hour transitions to the driver,
    then fit A (state dynamics) and B (action effect) via OLS. Returns
    (A, B) as np.ndarrays.
    """
    from pyspark.sql import Window
    win = Window.partitionBy("stay_id").orderBy("chart_hour")
    cols_needed = STATE_COLS + ["norepi", "fluid_ml"]

    df = driver_df.select(
        *cols_needed,
        *[F.lead(F.col(c), 1).over(win).alias(f"{c}_next") for c in STATE_COLS],
    ).dropna()

    pdf = df.sample(withReplacement=False, fraction=0.2, seed=CONFIG["seed"]) \
            .limit(20_000).toPandas()
    if len(pdf) < 200:
        raise RuntimeError(f"Too few transitions ({len(pdf)}) to fit model")

    S_t  = pdf[STATE_COLS].to_numpy()                  # (N, d)
    A_t  = pdf[["norepi", "fluid_ml"]].to_numpy()      # (N, 2)
    S_t1 = pdf[[f"{c}_next" for c in STATE_COLS]].to_numpy()

    X = np.hstack([S_t, A_t, np.ones((len(pdf), 1))])  # (N, d+3)
    coef, *_ = np.linalg.lstsq(X, S_t1, rcond=None)    # (d+3, d)
    A_mat = coef[:len(STATE_COLS)].T                   # (d, d)
    B_mat = coef[len(STATE_COLS):len(STATE_COLS) + 2].T  # (d, 2)
    bias  = coef[-1]                                    # (d,)
    print(f"  fit transition model on n={len(pdf)} transitions,"
          f" train residual std = {(S_t1 - X @ coef).std():.3f}")
    return A_mat, B_mat, bias


# ============================================================================
# Per-strategy forward simulation (runs on executor, pure NumPy).
# ============================================================================
def _score_sofa_from_state(state: np.ndarray, norepi: float, dopamine: float) -> int:
    """Compute total SOFA from a single state vector (order = STATE_COLS)."""
    s = dict(zip(STATE_COLS, state))
    r  = sofa_respiratory(s["pao2"], s["fio2"])
    c  = sofa_coagulation(s["platelets"])
    l  = sofa_liver(s["bilirubin"])
    cv = sofa_cardiovascular(s["map"], norepi, dopamine, 0.0, 0.0)
    n  = sofa_neurological(s["gcs"])
    rn = sofa_renal(s["creatinine"], s["urine_output"] * 24)  # hourly → 24h urine
    return min(24, r + c + l + cv + n + rn)


def _simulate_one(state0, strategy_cfg, A, B, bias, rng, horizon, sigma):
    """Run one Monte-Carlo rollout. Returns delta_sofa over horizon, IPTW log-weight."""
    state = state0.copy()
    cum_fluid = 0.0
    sofa_t0 = _score_sofa_from_state(state, 0.0, 0.0)
    log_iptw = 0.0
    for _ in range(horizon):
        # action selection by strategy rule
        map_idx = STATE_COLS.index("map")
        vaso = 0.1 if state[map_idx] < strategy_cfg["vaso_threshold_map"] else 0.0
        fluid = 0.0 if cum_fluid >= strategy_cfg["fluid_cap_ml"] else 500.0
        cum_fluid += fluid

        # transition with Gaussian noise
        noise = rng.normal(0, sigma, size=state.shape)
        state = A @ state + B @ np.array([vaso, fluid]) + bias + noise
        # keep within plausible physiology
        state = np.clip(state,
                        a_min=np.array([30, 30, 5, 50, 3, 5, 0.1, 0.1, 30, 0.21, 0]),
                        a_max=np.array([140, 200, 50, 100, 15, 500, 12, 30, 200, 1.0, 400]))
        # log-IPTW: simplistic — 1/prob of the chosen action; we assume
        # observed propensities are approximately uniform here, so log(1).
        # (Full IPTW would require re-fitting per-step; deferred to future work.)
        log_iptw += 0.0

    sofa_tH = _score_sofa_from_state(state, vaso, 0.0)
    return (sofa_tH - sofa_t0), log_iptw


def _per_partition_cf(iterator: Iterator, A, B, bias, strategies, horizon,
                      n_mc, sigma, seed):
    """
    For each (stay_id, initial_state_row), simulate every strategy × n_mc times
    and yield aggregated rows back to the driver.
    """
    rng = np.random.default_rng(seed)
    for row in iterator:
        state0 = np.array([row[c] if row[c] is not None else 0.0 for c in STATE_COLS])
        for strat_name, cfg in strategies.items():
            deltas = np.empty(n_mc)
            weights = np.empty(n_mc)
            for k in range(n_mc):
                d, lw = _simulate_one(state0, cfg, A, B, bias, rng,
                                      horizon, sigma)
                deltas[k], weights[k] = d, lw
            mean_d = float(deltas.mean())
            std_d  = float(deltas.std(ddof=1)) if n_mc > 1 else 0.0
            ci_lo  = float(np.percentile(deltas,  2.5))
            ci_hi  = float(np.percentile(deltas, 97.5))
            yield (row["stay_id"], row["subject_id"], row["icu_type"],
                   strat_name, mean_d, std_d, ci_lo, ci_hi)


CF_OUTPUT_SCHEMA = StructType([
    StructField("stay_id",     IntegerType(), False),
    StructField("subject_id",  IntegerType(), True),
    StructField("icu_type",    StringType(),  True),
    StructField("strategy",    StringType(),  False),
    StructField("mean_delta_sofa", DoubleType(), False),
    StructField("std_delta_sofa",  DoubleType(), False),
    StructField("ci_lo_delta_sofa", DoubleType(), False),
    StructField("ci_hi_delta_sofa", DoubleType(), False),
])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n-mc-rollouts", type=int, default=CONFIG["n_mc_samples"],
                    help="Monte Carlo rollouts per stay and strategy")
    ap.add_argument("--horizon-hours", type=int, default=CONFIG["horizon_hours"],
                    help="Counterfactual rollout horizon")
    args = ap.parse_args()
    CONFIG["n_mc_samples"] = args.n_mc_rollouts
    CONFIG["horizon_hours"] = args.horizon_hours

    paths = hdfs_io.paths()
    spark = (
        SparkSession.builder.appName(CONFIG["app_name"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # ---- 1. load stage-2 parquet ----------------------------------
        print(f"[1/4] Reading {paths['propensity']}")
        df = spark.read.parquet(paths["propensity"])

        # ---- 2. fit linear transition model ---------------------------
        print("[2/4] Fitting linear transition model (driver-side)")
        A_mat, B_mat, bias = fit_transition(df)

        # pick one INITIAL state per stay — the first hour with complete vitals
        print("[3/4] Distributed counterfactual simulation")
        initial_states = (
            df.dropna(subset=STATE_COLS)
              .groupBy("stay_id")
              .agg(
                  F.first("subject_id").alias("subject_id"),
                  F.first("icu_type").alias("icu_type"),
                  *[F.first(c).alias(c) for c in STATE_COLS],
              )
        )
        n_stays = initial_states.count()
        print(f"    simulating {n_stays:,} stays × {len(CF_STRATEGIES)} strategies × "
              f"{CONFIG['n_mc_samples']} MC → {n_stays * len(CF_STRATEGIES) * CONFIG['n_mc_samples']:,} rollouts")

        # Broadcast heavy read-only objects so executors share one copy
        bA    = spark.sparkContext.broadcast(A_mat)
        bB    = spark.sparkContext.broadcast(B_mat)
        bBias = spark.sparkContext.broadcast(bias)
        bStr  = spark.sparkContext.broadcast(CF_STRATEGIES)
        horizon, n_mc, sigma, seed = (
            CONFIG["horizon_hours"], CONFIG["n_mc_samples"],
            CONFIG["noise_sigma"],   CONFIG["seed"],
        )

        def _mp(it):
            return _per_partition_cf(
                it, bA.value, bB.value, bBias.value, bStr.value,
                horizon, n_mc, sigma, seed,
            )

        # Repartition so each executor gets roughly equal work
        rdd = initial_states.repartition(8).rdd.mapPartitions(_mp)
        cf  = spark.createDataFrame(rdd, schema=CF_OUTPUT_SCHEMA)

        # ---- 4. derive best_strategy + cf_survival_bonus --------------
        print(f"[4/4] Writing {paths['cf_outcomes']}")
        # pivot strategies → columns of means
        pivoted = cf.groupBy("stay_id", "subject_id", "icu_type") \
                    .pivot("strategy", list(CF_STRATEGIES.keys())) \
                    .agg(F.first("mean_delta_sofa"))

        strat_cols = list(CF_STRATEGIES.keys())
        # argmin across strategy columns
        best_expr = F.array(*[F.struct(F.col(s).alias("v"), F.lit(s).alias("name"))
                              for s in strat_cols])
        pivoted = pivoted.withColumn("best_struct", F.array_min(best_expr)) \
                         .withColumn("best_strategy", F.col("best_struct.name")) \
                         .withColumn("best_delta_sofa", F.col("best_struct.v")) \
                         .drop("best_struct")

        # bonus = observed ("standard_care") - best
        pivoted = pivoted.withColumn(
            "cf_survival_bonus",
            F.col("standard_care") - F.col("best_delta_sofa"),
        )

        hdfs_io.print_summary(pivoted, "Stage3 CF Outcomes")
        hdfs_io.write_parquet(pivoted, paths["cf_outcomes"], partition_by=["icu_type"])

        # ---- summary --------------------------------------------------
        print("\n=== Stage 3 summary ===")
        print("  mean E[ΔSOFA_72h] by strategy:")
        for s in strat_cols:
            m = pivoted.agg(F.mean(s).alias("m")).collect()[0]["m"]
            print(f"    {s:20}  {m:+.3f}")

        n_total = pivoted.count()
        n_ev    = pivoted.filter(F.col("best_strategy") == "early_vasopressor").count()
        print(f"\n  fraction where early_vasopressor is optimal: "
              f"{n_ev}/{n_total} = {n_ev/max(n_total,1):.2%}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
