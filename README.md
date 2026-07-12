# DistCF-SOFA

Distributed counterfactual SOFA scoring plus SARSA-lambda reinforcement learning
on a synthetic MIMIC-IV-like ICU cohort.

The pipeline uses PySpark/HDFS between stages:

1. `extract_mimic.py` - generate or extract cohort CSVs into `HDFS_ROOT/raw`
2. `stage1_sofa_scoring.py` - compute SOFA component and total scores
3. `stage2_propensity.py` - fit treatment propensity models and IPTW weights
4. `stage3_counterfactual.py` - simulate counterfactual treatment strategies
5. `stage4_sarsa_rl.py` - train per-ICU SARSA-lambda agents and FedAvg Q-table
6. `stage5_evaluation.py` - compute final policy evaluation metrics

Final metrics are written to:

```text
hdfs://<namenode>/sepsis/results/evaluation_report.csv
```

## Requirements

- Python 3.11 or 3.12
- Java runtime for Spark
- Hadoop CLI configured for HDFS, or the provided Docker Hadoop network
- Python packages from `requirements.txt`

## Local Linux/macOS Run

```bash
bash setup_distcf_env.sh
bash run_pipeline.sh --mini
```

Use `bash run_pipeline.sh` for the full 5000-patient synthetic cohort.

## Windows/Docker Run

If you already have the `docker-hadoop_default` network and `namenode`
container available:

```bat
run_docker.bat --mini
```

The Docker runner builds the pipeline image, creates HDFS directories, runs
data generation, executes all Spark stages, and writes the final report to
HDFS.

## Notes

When PostgreSQL MIMIC-IV is unavailable, `extract_mimic.py` deliberately falls
back to synthetic data and prints a warning. Synthetic output is for pipeline
validation only and is not clinically meaningful.
