#!/usr/bin/env python3.12
"""
DistCF-SOFA — Stage 5: Policy evaluation.

Six metrics comparing the trained DistCF-SOFA policy π* against the observed
clinician policy in our (synthetic) cohort:

  1. Policy value       — mean discounted cumulative reward under π* / observed
  2. CF ΔSOFA           — mean 72h SOFA change under recommended vs actual
  3. Variance reduction — std[outcome | CF-IS] vs std[outcome | standard IS]
  4. Mortality (IPTW)   — in-hospital mortality rate reweighted to π*
  5. AUC-ROC            — sepsis-onset prediction from SOFA + RL state
  6. Action agreement   — % of timesteps where π*(s) == clinician(s)

All metrics are written to /sepsis/results/evaluation_report.csv.
"""
from __future__ import annotations

import pickle
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, Window, functions as F

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from utils import hdfs_io
from utils.rl_utils import (
    N_ACTIONS, VASO_LEVELS, FLUID_LEVELS, n_states,
    discretise_state, compute_reward,
)

CONFIG = {
    "app_name":    "DistCF-SOFA/Stage5",
    "gamma":       0.99,
}


def load_policy_from_hdfs(hdfs_path: str) -> dict:
    """Load the Q-table artefact from HDFS, with local fallback for simple runs."""
    tmp = None
    if shutil.which("hdfs") is not None:
        with tempfile.NamedTemporaryFile(delete=False, suffix=".pkl") as fh:
            tmp = fh.name
        with open(tmp, "wb") as out:
            subprocess.run(["hdfs", "dfs", "-cat", hdfs_path], check=True, stdout=out)
        local_path = tmp
    else:
        local_path = "/tmp/sarsa_rl/global_Q.pkl"

    with open(local_path, "rb") as fh:
        policy = pickle.load(fh)
    if tmp is not None:
        Path(tmp).unlink(missing_ok=True)
    return policy


def write_report(local_path: str, hdfs_path: str) -> str:
    """Write the final report to HDFS when available, otherwise /tmp/results."""
    if shutil.which("hdfs") is not None:
        parent = hdfs_path.rsplit("/", 1)[0]
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", parent], check=True)
        subprocess.run(["hdfs", "dfs", "-put", "-f", local_path, hdfs_path], check=True)
        return hdfs_path

    out_path_local = "/tmp/results/evaluation_report.csv"
    Path(out_path_local).parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(local_path, out_path_local)
    return out_path_local


def closest_action(norepi, fluid_ml):
    if norepi   is None: norepi   = 0.0
    if fluid_ml is None: fluid_ml = 0.0
    vi = int(np.argmin(np.abs(VASO_LEVELS  - norepi)))
    fi = int(np.argmin(np.abs(FLUID_LEVELS - fluid_ml)))
    return vi * len(FLUID_LEVELS) + fi


def main():
    paths = hdfs_io.paths()
    spark = (
        SparkSession.builder.appName(CONFIG["app_name"])
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        print("[1/6] Loading artefacts from HDFS")
        sofa = spark.read.parquet(paths["sofa"])
        cf   = spark.read.parquet(paths["cf_outcomes"]).select("stay_id", "cf_survival_bonus")
        prop = spark.read.parquet(paths["propensity"]).select(
            "stay_id", "chart_hour",
            "iptw_vaso_binary", "iptw_fluid_hi", "iptw_antibiotic_early",
        )
        policy = load_policy_from_hdfs(paths["policy"] + "/global_Q.pkl")
        Q = policy["Q"]
        print(f"    Q table: {Q.shape}")

        joined = (
            sofa.join(cf,   on="stay_id",                  how="left")
                .join(prop, on=["stay_id", "chart_hour"],  how="left")
        )
        joined = (
            joined
            .withColumnRenamed("norepi", "norepinephrine_dose")
            .withColumnRenamed("dopamine", "dopamine_dose")
            .withColumn("norepi", F.col("norepinephrine_dose"))
        )

        pdf = joined.toPandas()
        print(f"    eval rows: {len(pdf):,}")

        print("[2/6] Computing π*(s), observed actions, agreement rate")
        state_idx_arr = np.array([discretise_state(r) for _, r in pdf.iterrows()])
        pdf["state_idx"]   = state_idx_arr
        pdf["a_star"]      = np.argmax(Q[state_idx_arr], axis=1)
        pdf["a_observed"]  = [closest_action(n, f) for n, f in zip(pdf["norepi"], pdf["fluid_ml"])]
        pdf["agree"]       = (pdf["a_star"] == pdf["a_observed"]).astype(int)
        agree_rate = float(pdf["agree"].mean())
        print(f"    action agreement = {agree_rate:.2%}")

        pdf["reward"] = [
            compute_reward(d, cb, fl, m, died_terminal=None)
            for d, cb, fl, m in zip(
                pdf["delta_sofa"], pdf["cf_survival_bonus"],
                pdf["fluid_ml"], pdf["map"],
            )
        ]

        print("[3/6] Policy value (discounted return)")
        def _discounted(series):
            rewards = series.to_numpy(dtype=float)
            gammas  = np.power(CONFIG["gamma"], np.arange(len(rewards)))
            return float((rewards * gammas).sum())

        pdf_sorted = pdf.sort_values(["stay_id", "chart_hour"])
        G_observed = pdf_sorted.groupby("stay_id")["reward"].apply(_discounted)
        pdf_sorted["reward_starred"] = pdf_sorted["reward"] * pdf_sorted["agree"]
        G_starred  = pdf_sorted.groupby("stay_id")["reward_starred"].apply(_discounted)
        v_obs      = float(G_observed.mean())
        v_star_lb  = float(G_starred.mean())
        print(f"    observed value = {v_obs:+.3f},  π* lower bound = {v_star_lb:+.3f}")

        print("[4/6] CF ΔSOFA comparison")
        mean_dsofa_obs = float(pdf.groupby("stay_id")["delta_sofa"].last().mean())
        cf_pdf = pdf.groupby("stay_id")["cf_survival_bonus"].first()
        mean_dsofa_cf = float((pdf.groupby("stay_id")["delta_sofa"].last() - cf_pdf).mean())
        print(f"    observed ΔSOFA = {mean_dsofa_obs:+.3f},  CF ΔSOFA = {mean_dsofa_cf:+.3f}")

        print("[5/6] Variance reduction (standard IS vs CF-IS)")
        iptw = pdf["iptw_vaso_binary"].fillna(1.0).to_numpy()
        out  = pdf["reward"].to_numpy()
        std_is = float(np.std(iptw * out))
        std_cfis = float(np.std(pdf["agree"].to_numpy() * iptw * out))
        var_reduction = 1.0 - (std_cfis**2) / max(std_is**2, 1e-9)
        print(f"    std[IS] = {std_is:.3f},  std[CF-IS] = {std_cfis:.3f}, "
              f"variance reduction = {var_reduction:.2%}")

        print("[6/6] IPTW mortality estimate and AUC")
        stay = pdf.groupby("stay_id").agg({
            "died_in_hospital":  "first",
            "iptw_vaso_binary":  "mean",
            "agree":             "mean",
        }).reset_index()
        stay["iptw_cf"] = stay["iptw_vaso_binary"].fillna(1.0) * stay["agree"].clip(lower=1e-3)
        obs_mort = float(stay["died_in_hospital"].mean())
        pi_mort  = float(
            (stay["died_in_hospital"] * stay["iptw_cf"]).sum() / max(stay["iptw_cf"].sum(), 1e-9)
        )
        print(f"    observed mortality = {obs_mort:.2%},  π* IPTW mortality = {pi_mort:.2%}")

        from sklearn.metrics import roc_auc_score
        from sklearn.linear_model import LogisticRegression
        mask = pdf["sofa_total"].notna() & pdf["sepsis_onset"].notna()
        if mask.sum() > 10 and pdf.loc[mask, "sepsis_onset"].nunique() > 1:
            X = pdf.loc[mask, ["sofa_total", "map", "heart_rate", "gcs", "creatinine"]].fillna(0)
            y = pdf.loc[mask, "sepsis_onset"].astype(int)
            lr = LogisticRegression(max_iter=500, n_jobs=1).fit(X, y)
            auc = float(roc_auc_score(y, lr.predict_proba(X)[:, 1]))
        else:
            auc = float("nan")
        print(f"    AUC = {auc:.4f}")

        report = pd.DataFrame([
            ("policy_value_observed",   v_obs),
            ("policy_value_pi_star_lb", v_star_lb),
            ("mean_delta_sofa_observed", mean_dsofa_obs),
            ("mean_delta_sofa_cf",       mean_dsofa_cf),
            ("std_IS",                   std_is),
            ("std_CF_IS",                std_cfis),
            ("variance_reduction",       var_reduction),
            ("mortality_observed",       obs_mort),
            ("mortality_pi_star_iptw",   pi_mort),
            ("auc_sepsis_onset",         auc),
            ("action_agreement_rate",    agree_rate),
        ], columns=["metric", "value"])

        print("\n=== Stage 5 final report ===")
        print(report.to_string(index=False))

        with tempfile.NamedTemporaryFile(delete=False, suffix=".csv", mode="w") as fh:
            report.to_csv(fh.name, index=False)
            tmp = fh.name
        
        written_path = write_report(tmp, paths["results"] + "/evaluation_report.csv")
        Path(tmp).unlink()
        print(f"\nwrote {written_path}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
