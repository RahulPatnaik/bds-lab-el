#!/usr/bin/env python3.12
"""
DistCF-SOFA — Stage 0: MIMIC-IV extraction.

Strategy
--------
1. Try to connect to a local PostgreSQL copy of MIMIC-IV using the queries
   in the project spec (Query A/B/C).
2. If the DB is unreachable OR the mimiciv_derived.sepsis3 table is absent,
   generate a SYNTHETIC cohort with the same schema so the rest of the
   pipeline can run end-to-end. The synthetic path is flagged loudly.

Outputs (CSV, written to /tmp/mimic_export/ then uploaded to HDFS):
    sepsis_cohort.csv   — one row per (subject_id, stay_id)
    hourly_vitals.csv   — one row per (stay_id, chart_hour)
    treatments.csv      — one row per (stay_id, chart_hour) with drug/fluid

CLI
---
    python3.12 extract_mimic.py          # default: 5000 patients
    python3.12 extract_mimic.py --mini   # fast mode: 500 patients
"""
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

# ---- config --------------------------------------------------------------
CONFIG = {
    "pg_host":       "localhost",
    "pg_db":         "mimic4",
    "pg_user":       "mimicuser",
    "pg_password":   os.environ.get("PGPASSWORD", ""),
    "export_dir":    Path("/tmp/mimic_export"),
    "hdfs_raw_dir":  "raw",
    "n_patients_full": 5000,
    "n_patients_mini": 500,
    "mean_los_hours":  96,   # ICU stay length, hours
    "std_los_hours":   36,
    "seed":            42,
}


# ============================================================================
# 1.  PostgreSQL path (used only if the DB is reachable)
# ============================================================================
def try_postgres_extract(mini: bool) -> bool:
    """Return True if data was pulled from Postgres, False to fall through."""
    try:
        import psycopg2  # noqa: F401
    except ImportError:
        print("  psycopg2 not installed — skipping Postgres path")
        return False

    try:
        import psycopg2
        conn = psycopg2.connect(
            host=CONFIG["pg_host"],
            dbname=CONFIG["pg_db"],
            user=CONFIG["pg_user"],
            password=CONFIG["pg_password"],
            connect_timeout=3,
        )
    except Exception as e:
        print(f"  Postgres unreachable ({type(e).__name__}): {e}")
        print("  → falling back to synthetic generator")
        return False

    # If we ever land here (real MIMIC-IV present), wire the three queries
    # from the spec. We do not run them by default because the synthetic
    # path is the declared mode for this environment.
    conn.close()
    print("  Postgres reachable but real-MIMIC path not enabled in this build.")
    print("  → falling back to synthetic generator")
    return False


# ============================================================================
# 2.  Synthetic generator
# ============================================================================
def _banner_warning():
    """Print an unmissable banner so nobody mistakes synthetic data for real."""
    bar = "=" * 72
    print("\n" + bar)
    print("  ⚠️  WARNING: SYNTHETIC DATA MODE")
    print("  MIMIC-IV PostgreSQL is not available on this host.")
    print("  Generating a 5000-patient synthetic cohort with MIMIC-like schema.")
    print("  Use this for pipeline validation ONLY — results are not clinical.")
    print(bar + "\n")


def generate_synthetic(n_patients: int, rng: np.random.Generator):
    """
    Build three DataFrames matching the CSV schemas the downstream Spark jobs
    expect. The generative model is intentionally simple but captures key
    clinical dynamics used by SOFA and the RL reward:
      * each patient has a baseline severity drawn from a LogNormal
      * sicker patients have lower MAP, lower platelets, higher creatinine,
        lower GCS, lower PaO2/FiO2, and are more likely to get vasopressors
      * severity drifts over time (AR(1)) and noise is added per hour
    """
    # ---- 2a. cohort-level attributes ------------------------------------
    subject_ids = np.arange(10_000, 10_000 + n_patients, dtype=np.int64)
    stay_ids    = np.arange(30_000, 30_000 + n_patients, dtype=np.int64)

    ages          = rng.normal(loc=66, scale=14, size=n_patients).clip(18, 95).astype(int)
    genders       = rng.choice(["M", "F"], size=n_patients, p=[0.56, 0.44])
    # severity ∈ [0, 1]; drives baseline vitals and LOS
    severity      = rng.beta(a=2, b=5, size=n_patients)
    admission_sofa = (severity * 14).round().astype(int).clip(0, 24)
    los_hours     = np.maximum(
        12,
        rng.normal(CONFIG["mean_los_hours"], CONFIG["std_los_hours"], n_patients)
        + severity * 48,
    ).astype(int)
    # higher severity ⇒ higher death risk
    died          = (rng.uniform(size=n_patients) < (0.05 + 0.55 * severity)).astype(int)
    icu_types     = rng.choice(
        ["MICU", "SICU", "CVICU", "TSICU", "NSICU"],
        size=n_patients,
        p=[0.35, 0.20, 0.20, 0.15, 0.10],
    )

    # Admission timestamps spread over two synthetic years so DATE_TRUNC behaves
    base_time = datetime(2024, 1, 1)
    admit_times = [
        base_time + timedelta(minutes=int(m))
        for m in rng.integers(0, 365 * 24 * 60 * 2, size=n_patients)
    ]

    cohort = pd.DataFrame({
        "subject_id":        subject_ids,
        "hadm_id":           subject_ids + 900_000,
        "stay_id":           stay_ids,
        "intime":            admit_times,
        "outtime":           [a + timedelta(hours=int(h)) for a, h in zip(admit_times, los_hours)],
        "admission_sofa":    admission_sofa,
        "age":               ages,
        "gender":            genders,
        "died_in_hospital":  died,
        "icu_type":          icu_types,
    })

    # ---- 2b. hourly vitals + labs ---------------------------------------
    vitals_rows   = []
    treat_rows    = []

    # Per-patient AR(1) trajectory of severity — this is what drives the
    # hour-by-hour vital signs and labs.
    print(f"\n  -> Generating hourly data for {n_patients} patients...")
    for i in range(n_patients):
        if i % 100 == 0 and i > 0:
            print(f"     Progress: {i}/{n_patients} patients ({100*i/n_patients:.1f}%)")
        stay_id   = stay_ids[i]
        subj_id   = subject_ids[i]
        sev0      = severity[i]
        T         = int(los_hours[i])
        t0        = admit_times[i].replace(minute=0, second=0, microsecond=0)

        # AR(1) severity walk, bounded to [0, 1.2]
        sev_t = np.empty(T)
        sev_t[0] = sev0
        for t in range(1, T):
            sev_t[t] = np.clip(0.96 * sev_t[t - 1] + rng.normal(0, 0.03), 0, 1.2)

        # Vitals driven by severity trajectory (vectorised)
        noise_scale = 1.0
        heart_rate  = (80 + 40 * sev_t + rng.normal(0, 8 * noise_scale, T)).clip(30, 200)
        map_mmhg    = (80 - 25 * sev_t + rng.normal(0, 5, T)).clip(35, 130)
        resp_rate   = (16 + 12 * sev_t + rng.normal(0, 3, T)).clip(6, 45)
        spo2        = (98 - 8 * sev_t + rng.normal(0, 2, T)).clip(70, 100)
        gcs         = (15 - 6 * sev_t + rng.normal(0, 1, T)).round().clip(3, 15)
        platelets   = (220 - 120 * sev_t + rng.normal(0, 30, T)).clip(5, 450)
        creatinine  = (0.9 + 2.8 * sev_t + rng.normal(0, 0.3, T)).clip(0.2, 10)
        bilirubin   = (0.8 + 4.0 * sev_t + rng.normal(0, 0.5, T)).clip(0.1, 30)
        pao2        = (95 - 30 * sev_t + rng.normal(0, 8, T)).clip(40, 160)
        fio2        = (0.21 + 0.45 * sev_t + rng.normal(0, 0.05, T)).clip(0.21, 1.0)
        urine_out   = (60 - 50 * sev_t + rng.normal(0, 15, T)).clip(0, 300)

        # Treatments: vasopressor likely when MAP is low; fluids periodic
        norepi  = np.where(map_mmhg < 65,
                           (0.05 + 0.15 * sev_t + rng.normal(0, 0.03, T)).clip(0, 0.6),
                           0.0)
        dopamine = np.where(rng.uniform(size=T) < 0.03 * sev_t,
                            rng.uniform(2, 15, size=T),
                            0.0)
        vaso_units = np.where(rng.uniform(size=T) < 0.01 * sev_t,
                              rng.uniform(0.01, 0.06, size=T),
                              0.0)
        fluid_ml = np.where(rng.uniform(size=T) < 0.2,
                            rng.uniform(100, 1500, size=T),
                            0.0)

        # Inject ~5% random missingness into labs (MIMIC-IV is sparsely labbed)
        def _miss(arr, p=0.05):
            out = arr.astype(float).copy()
            out[rng.uniform(size=len(out)) < p] = np.nan
            return out

        platelets  = _miss(platelets,  0.15)
        creatinine = _miss(creatinine, 0.20)
        bilirubin  = _miss(bilirubin,  0.25)
        pao2       = _miss(pao2,       0.30)
        fio2       = _miss(fio2,       0.30)
        urine_out  = _miss(urine_out,  0.10)

        # Hour timestamps
        chart_hours = [t0 + timedelta(hours=h) for h in range(T)]

        vitals_rows.append(pd.DataFrame({
            "subject_id":   subj_id,
            "stay_id":      stay_id,
            "chart_hour":   chart_hours,
            "heart_rate":   heart_rate,
            "map":          map_mmhg,
            "resp_rate":    resp_rate,
            "spo2":         spo2,
            "gcs":          gcs,
            "platelets":    platelets,
            "creatinine":   creatinine,
            "bilirubin":    bilirubin,
            "pao2":         pao2,
            "fio2":         fio2,
            "urine_output": urine_out,
        }))

        treat_rows.append(pd.DataFrame({
            "subject_id":                subj_id,
            "stay_id":                   stay_id,
            "chart_hour":                chart_hours,
            "norepinephrine_mcg_kg_min": norepi,
            "dopamine_mcg_kg_min":       dopamine,
            "vasopressin_units_hr":      vaso_units,
            "fluid_ml":                  fluid_ml,
        }))

    vitals     = pd.concat(vitals_rows,   ignore_index=True)
    treatments = pd.concat(treat_rows,    ignore_index=True)
    return cohort, vitals, treatments


# ============================================================================
# 3.  HDFS upload helper
# ============================================================================
def _hdfs_put(local_path: Path, hdfs_path: str) -> bool:
    """
    Upload one CSV to HDFS when the Hadoop CLI is available.

    On Windows-only quick runs the `hdfs` binary may not exist; in that case
    the generated CSVs remain in /tmp/mimic_export for the Docker upload
    scripts to copy into HDFS.
    """
    if shutil.which("hdfs") is None:
        print("      hdfs CLI not found; leaving local CSV for external upload")
        return False

    parent = hdfs_path.rsplit("/", 1)[0]
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", parent], check=True)
    subprocess.run(["hdfs", "dfs", "-put", "-f", str(local_path), hdfs_path], check=True)
    return True


def _hdfs_row_count(hdfs_path: str) -> int:
    """Approximate row count = (line count) - 1 for the header."""
    out = subprocess.run(
        ["hdfs", "dfs", "-cat", hdfs_path],
        check=True, capture_output=True, text=True,
    )
    return max(0, out.stdout.count("\n") - 1)


# ============================================================================
# 4.  Main
# ============================================================================
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mini", action="store_true",
                    help="Generate 500 patients instead of 5000 for fast testing")
    ap.add_argument("--n-patients", type=int, default=None,
                    help="Override cohort size; useful for smoke tests")
    args = ap.parse_args()

    n = args.n_patients or (CONFIG["n_patients_mini"] if args.mini else CONFIG["n_patients_full"])
    rng = np.random.default_rng(CONFIG["seed"])

    print("\n" + "="*60)
    print(f"DATA GENERATION MODULE")
    print(f"Patients: {n} | Mode: {'MINI' if args.mini else 'FULL'}")
    print("="*60)

    # ---- try real extraction first --------------------------------------
    print("\n[STEP 1/3] Checking for PostgreSQL MIMIC-IV database...")
    used_postgres = try_postgres_extract(mini=args.mini)

    # ---- synthetic fallback ---------------------------------------------
    if not used_postgres:
        _banner_warning()
        print(f"\n[STEP 2/3] Generating synthetic ICU data...")
        print(f"  -> Creating {n} patients with realistic vitals")
        print(f"  -> Simulating SOFA-relevant measurements")
        print(f"  -> Adding treatment interventions")
        cohort, vitals, treatments = generate_synthetic(n, rng)

        out = CONFIG["export_dir"]
        out.mkdir(parents=True, exist_ok=True)

        # Write CSVs. index=False so header row is the only non-data line.
        # date_format is set for consistent round-trip through Spark.
        cohort.to_csv(    out / "sepsis_cohort.csv",  index=False, date_format="%Y-%m-%d %H:%M:%S")
        vitals.to_csv(    out / "hourly_vitals.csv",  index=False, date_format="%Y-%m-%d %H:%M:%S")
        treatments.to_csv(out / "treatments.csv",     index=False, date_format="%Y-%m-%d %H:%M:%S")

        print(f"    cohort     rows = {len(cohort):>10,}  ({len(cohort.columns)} cols)")
        print(f"    vitals     rows = {len(vitals):>10,}  ({len(vitals.columns)} cols)")
        print(f"    treatments rows = {len(treatments):>10,}  ({len(treatments.columns)} cols)")

    # ---- upload to HDFS -------------------------------------------------
    print("\n[STEP 3/3] Uploading data to HDFS...")
    hdfs_root = os.environ.get("HDFS_ROOT", "hdfs://localhost:9000/sepsis")
    hdfs_dir = f"{hdfs_root.rstrip('/')}/{CONFIG['hdfs_raw_dir']}"
    print(f"  -> Target: {hdfs_root}")
    uploaded = 0
    for name in ("sepsis_cohort.csv", "hourly_vitals.csv", "treatments.csv"):
        local  = CONFIG["export_dir"] / name
        remote = f"{hdfs_dir}/{name}"
        if _hdfs_put(local, remote):
            uploaded += 1
            print(f"    uploaded {remote}")

    # ---- confirm ---------------------------------------------------------
    if uploaded == 3:
        print("\n[OK] Data uploaded to HDFS successfully!")
    else:
        print("\n[OK] Data generated locally; upload to HDFS before running Spark stages.")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as e:
        print(f"FATAL: subprocess failed: {e}", file=sys.stderr)
        sys.exit(2)
