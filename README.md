# DistCF-SOFA

Distributed counterfactual SOFA scoring + SARSA-λ RL pipeline on Hadoop/PySpark.
Runs on a single-node HDFS with a synthetic MIMIC-IV-like cohort.

## Prerequisites

- Hadoop (HDFS + YARN running)
- Miniconda / Anaconda
- Java 11 or 17

## Setup

```bash
bash setup_distcf_env.sh
```

Creates conda env `distcf` (Python 3.12), installs PySpark 3.5.0 + deps,
and creates `/sepsis/{raw,sofa,propensity,cf_outcomes,policy,results}` in HDFS.

## Run

```bash
# fast: 500 synthetic patients (~3 min)
bash run_pipeline.sh --mini

# full: 5000 patients
bash run_pipeline.sh
```

Final metrics are printed to stdout and written to
`hdfs:///sepsis/results/evaluation_report.csv`.

## Pipeline stages

1. `extract_mimic.py` — synthetic cohort → HDFS CSVs
2. `stage1_sofa_scoring.py` — 6-component SOFA via PySpark UDFs
3. `stage2_propensity.py` — IPTW weights via Spark MLlib
4. `stage3_counterfactual.py` — 5 strategies × 50 MC rollouts
5. `stage4_sarsa_rl.py` — per-ICU SARSA-λ + FedAvg Q-table
6. `stage5_evaluation.py` — policy-value, CF-IS variance, AUC, agreement
