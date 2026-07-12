#!/usr/bin/env python3.12
"""
DistCF-SOFA — Stage 4: Distributed SARSA-λ RL agent.

Patients are partitioned by their first ICU type (MICU / SICU / CVICU /
TSICU / NSICU). Inside each Spark partition we train a tabular SARSA-λ
agent on replayed episodes (one episode = one stay's observed trajectory).
After training, we `collect()` the Q-tables and apply FedAvg — simple
element-wise mean — to produce a single global Q-table that is then
pickled to HDFS.

Security note
-------------
The spec mandates `global_Q.pkl`. We generate the file locally from a
NumPy array we computed in this process — there is no untrusted input
being deserialised. Downstream Stage 5 does load this pickle; only load
it from paths the pipeline itself produced.
"""
from __future__ import annotations

import pickle
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import numpy as np
from pyspark.sql import SparkSession, Window, functions as F

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from utils import hdfs_io
from utils.rl_utils import (
    STATE_FEATURES, N_ACTIONS, VASO_LEVELS, FLUID_LEVELS,
    n_states, discretise_state, compute_reward, sarsa_lambda_train, fedavg,
)

CONFIG = {
    "app_name":    "DistCF-SOFA/Stage4",
    "n_episodes":  500,
    "alpha":       0.01,
    "gamma":       0.99,
    "lambda":      0.9,
    "epsilon":     0.1,
    "eps_decay":   0.99,
    "seed":        2026,
}


def put_file(local_path: str, hdfs_path: str, fallback_path: str) -> str:
    """Write an artifact to HDFS when available, otherwise to a local fallback."""
    if shutil.which("hdfs") is not None:
        parent = hdfs_path.rsplit("/", 1)[0]
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", parent], check=True)
        subprocess.run(["hdfs", "dfs", "-put", "-f", local_path, hdfs_path], check=True)
        return hdfs_path

    Path(fallback_path).parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(local_path, fallback_path)
    return fallback_path


def closest_action(norepi, fluid_ml):
    """Snap observed (norepi, fluid) to the nearest discrete action index."""
    if norepi   is None: norepi   = 0.0
    if fluid_ml is None: fluid_ml = 0.0
    vi = int(np.argmin(np.abs(VASO_LEVELS  - norepi)))
    fi = int(np.argmin(np.abs(FLUID_LEVELS - fluid_ml)))
    return vi * len(FLUID_LEVELS) + fi


def build_episodes_for_partition(rows):
    """
    Given an iterator of row dicts for ONE ICU partition, build per-stay
    episode lists and return them. Each episode is a list of
    (state_idx, action_idx, reward) tuples in chronological order.
    """
    episodes_by_stay = {}
    last_seen = {}
    for row in rows:
        stay = row["stay_id"]
        state_idx = discretise_state(row)
        act_idx   = closest_action(row.get("norepi"), row.get("fluid_ml"))
        reward    = compute_reward(
            row.get("delta_sofa"), row.get("cf_survival_bonus"),
            row.get("fluid_ml"),   row.get("map"),
            died_terminal=None,   # per-step; terminal added at end
        )
        episodes_by_stay.setdefault(stay, []).append(
            (state_idx, act_idx, float(reward))
        )
        last_seen[stay] = row

    # Add terminal reward using died_in_hospital on the final hour of each stay
    for stay, traj in episodes_by_stay.items():
        died = bool(last_seen[stay].get("died_in_hospital", 0))
        s_last, a_last, r_last = traj[-1]
        traj[-1] = (s_last, a_last, r_last + (-10.0 if died else 10.0))

    return list(episodes_by_stay.values())


def main():
    paths = hdfs_io.paths()
    spark = (
        SparkSession.builder.appName(CONFIG["app_name"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        # ---- 1. assemble the joined RL table --------------------------
        print("[1/4] Joining SOFA + CF outcomes to build RL state rows")
        sofa = spark.read.parquet(paths["sofa"])
        cf   = spark.read.parquet(paths["cf_outcomes"]) \
                    .select("stay_id", "cf_survival_bonus")
        joined = sofa.join(cf, on="stay_id", how="left")

        # derive extra state features required by STATE_FEATURES
        win = Window.partitionBy("stay_id").orderBy("chart_hour")
        joined = (
            joined
            .withColumn("pao2_fio2_ratio",
                        F.when(F.col("fio2") > 0, F.col("pao2") / F.col("fio2")).otherwise(F.lit(0.0)))
            .withColumn("cumulative_fluid_ml",
                        F.sum(F.coalesce(F.col("fluid_ml"), F.lit(0.0))).over(
                            win.rowsBetween(Window.unboundedPreceding, 0)))
            .withColumn("gender_enc",
                        F.when(F.col("gender") == "M", 1).otherwise(0))
            .withColumn("hours_since_icu_admit",
                        F.row_number().over(win) - 1)
            .withColumn("hours_since_sepsis_onset",
                        F.sum(F.col("sepsis_onset")).over(
                            win.rowsBetween(Window.unboundedPreceding, 0)))
            .withColumnRenamed("norepi",   "norepinephrine_dose")
            .withColumnRenamed("dopamine", "dopamine_dose")
        )
        # carry a copy of norepi for action snapping
        joined = joined.withColumn("norepi", F.col("norepinephrine_dose"))

        keep = list(set(
            STATE_FEATURES + [
                "stay_id", "icu_type", "chart_hour",
                "norepi", "fluid_ml", "map", "delta_sofa",
                "died_in_hospital", "cf_survival_bonus",
            ]
        ))
        joined = joined.select(*[c for c in keep if c in joined.columns])

        n_rows = joined.count()
        print(f"    RL rows: {n_rows:,}")

        # ---- 2. partition by ICU type and train SARSA-λ per partition -
        print(f"[2/4] Partitioning by icu_type and training (episodes={CONFIG['n_episodes']})")
        keys = [r["icu_type"] for r in joined.select("icu_type").distinct().collect()]
        keys = [k for k in keys if k is not None]
        print(f"    ICU partitions: {keys}")

        cfg = CONFIG

        def _train_partition(rows_iter):
            rows = [r.asDict(recursive=True) for r in rows_iter]
            if not rows:
                return iter([])
            icu = rows[0].get("icu_type") or "UNKNOWN"
            episodes = build_episodes_for_partition(rows)
            print(f"    [executor] icu={icu}  stays={len(episodes)}  "
                  f"hours={sum(len(e) for e in episodes)}")
            Q = sarsa_lambda_train(
                episodes,
                n_episodes=cfg["n_episodes"],
                alpha=cfg["alpha"], gamma=cfg["gamma"], lam=cfg["lambda"],
                epsilon=cfg["epsilon"], eps_decay=cfg["eps_decay"],
                seed=cfg["seed"],
            )
            mean_val = float(Q.max(axis=1).mean())
            return iter([(icu, mean_val, Q.tobytes())])

        partitioned = joined.repartition(len(keys), "icu_type")
        trained = partitioned.rdd.mapPartitions(_train_partition).collect()

        q_list = []
        print("\n  per-partition results:")
        for icu, mean_val, q_bytes in trained:
            Q = np.frombuffer(q_bytes, dtype=np.float32).reshape(n_states(), N_ACTIONS).copy()
            q_list.append(Q)
            print(f"    icu={icu:6}  mean V(s) = {mean_val:+.3f}")

        # ---- 3. FedAvg -----------------------------------------------
        print("\n[3/4] FedAvg across ICU Q-tables")
        if not q_list:
            raise RuntimeError("No partitions trained — check the data join")
        Q_global = fedavg(q_list)
        print(f"    Q_global shape = {Q_global.shape}, "
              f"mean = {Q_global.mean():+.4f}, max = {Q_global.max():+.3f}")

        # ---- 4. write pickle to HDFS ---------------------------------
        out_path = paths["policy"] + "/global_Q.pkl"
        print(f"\n[4/4] Writing {out_path}")
        with tempfile.NamedTemporaryFile(delete=False, suffix=".pkl") as fh:
            pickle.dump({
                "Q":              Q_global,
                "n_states":       n_states(),
                "n_actions":      N_ACTIONS,
                "vaso_levels":    VASO_LEVELS.tolist(),
                "fluid_levels":   FLUID_LEVELS.tolist(),
                "state_features": STATE_FEATURES,
                "config":         CONFIG,
            }, fh)
            tmp = fh.name
        
        written_path = put_file(tmp, out_path, "/tmp/sarsa_rl/global_Q.pkl")
        Path(tmp).unlink()
        print(f"    wrote global_Q.pkl to {written_path}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
