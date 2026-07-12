# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

DistCF-SOFA: a 6-stage distributed pipeline (PySpark) that computes SOFA organ-dysfunction
scores on a synthetic MIMIC-IV-like ICU cohort, estimates treatment propensity, simulates
counterfactual treatment strategies, trains a federated SARSA(λ) RL policy, and evaluates
that policy against observed clinician behavior. It's a causal-inference / RL research
pipeline, not a service — there is no API server or UI.

When PostgreSQL MIMIC-IV is unreachable (the default for this environment), `extract_mimic.py`
silently falls back to generating a synthetic cohort with the same schema. Treat any results
as pipeline-validation only, never as clinical findings, unless the synthetic-data banner is
absent from the run output.

## Running the pipeline

Stages communicate **only via HDFS** (`hdfs_io.py` enforces this — no local-disk handoff
between stages). A running Hadoop cluster (real or Dockerized) is required.

### Linux/macOS (native Hadoop + conda)

```bash
bash setup_distcf_env.sh        # one-time: conda env 'distcf', HDFS dirs under /sepsis
bash run_pipeline.sh --mini     # fast: 500-patient synthetic cohort
bash run_pipeline.sh            # full: 5000-patient cohort
bash run_pipeline.sh --skip-extract   # reuse existing /sepsis/raw/*.csv
```

`setup_distcf_env.sh` assumes Hadoop/YARN daemons are already running (`start-dfs.sh` /
`start-yarn.sh`) — it never starts or reformats them. It writes
`~/miniconda3/envs/distcf/distcf_env.sh`, which `run_pipeline.sh` sources for
`JAVA_HOME`/`HADOOP_HOME`/`PYSPARK_PYTHON` and the Java 17 `--add-opens` flags Spark needs.

### Windows/Docker

Requires an existing `docker-hadoop_default` network with a `namenode` container:

```bat
run_docker.bat --mini
```

This builds the pipeline image, creates HDFS dirs, and runs every stage as a separate
`docker run` against the shared Hadoop network (see `docker-compose.yml` / `Dockerfile`).

### Running a single stage manually

Each `stageN_*.py` is a normal `spark-submit` target and can be run independently once
upstream HDFS data exists:

```bash
spark-submit --master 'local[2]' --driver-memory 3G \
    --conf spark.sql.session.timeZone=UTC \
    --py-files utils/sofa_udfs.py,utils/hdfs_io.py,utils/__init__.py,utils/rl_utils.py \
    stage3_counterfactual.py --n-mc-rollouts 10 --horizon-hours 72
```

`stage1`/`stage2`/`stage4` read their inputs straight from `hdfs_io.paths()`; `stage3` and
`stage4` additionally accept CLI flags (`--n-mc-rollouts`, `--horizon-hours` for stage 3).

### Linting / tests

There is no test suite or linter configured in this repo. `utils/sofa_udfs.py` is written
to be pure-Python and Spark-free specifically so its scoring functions *could* be unit
tested directly without spinning up a SparkSession — if you add tests, that module is the
natural starting point.

## Architecture

### Stage pipeline and HDFS contract

All cross-stage paths are centralized in `utils/hdfs_io.py:paths()` — never hardcode an
HDFS path in a stage script. The contract:

```
extract_mimic.py        → /sepsis/raw/{sepsis_cohort,hourly_vitals,treatments}.csv
stage1_sofa_scoring.py  → /sepsis/sofa            (Parquet, partitioned by icu_type)
stage2_propensity.py    → /sepsis/propensity       (Parquet, partitioned by icu_type)
stage3_counterfactual.py→ /sepsis/cf_outcomes      (Parquet, partitioned by icu_type)
stage4_sarsa_rl.py      → /sepsis/policy/global_Q.pkl
stage5_evaluation.py    → /sepsis/results/evaluation_report.csv
```

Every stage's `main()` reads its inputs via `hdfs_io.read_csv`/`spark.read.parquet` and
writes via `hdfs_io.write_parquet`, so changing `HDFS_ROOT` (env var, default
`hdfs://localhost:9000/sepsis`) repoints the whole pipeline at once — useful for the Docker
path where it's `hdfs://namenode:9000/sepsis`.

`utils/sofa_udfs.py`, `utils/hdfs_io.py`, `utils/rl_utils.py`, `utils/__init__.py` are shipped
to Spark executors via `--py-files` (native run) or baked into the Docker image (Docker run) —
if you add a new shared module, it must be added to **both** `PY_FILES` in `run_pipeline.sh`
and the `spark.sparkContext.addPyFile(...)` loop inside stages that use `mapPartitions`/UDFs
(see `stage1_sofa_scoring.py`'s explicit `addPyFile` calls — these exist because
`--py-files` alone doesn't always reach UDF closures).

### SOFA scoring (Stage 1)

`utils/sofa_udfs.py` holds six pure-Python organ-subscore functions (respiratory,
coagulation, liver, cardiovascular, neurological, renal), each returning an int in [0, 4].
They're deliberately Spark-free so the scoring *rules* are testable/reviewable in isolation;
`stage1_sofa_scoring.py` wraps them as `F.udf(...)` and sums the six subscores into
`sofa_total` (capped at 24). Baseline SOFA = first recorded hour per stay; `sepsis_onset` is
flagged when `delta_sofa >= 2` (Sepsis-3 definition).

Labs are forward-filled per stay over an 8-hour trailing window (`forward_fill_hours`) before
scoring, since raw labs are sparse (drawn every few hours, not hourly).

### Propensity + IPTW (Stage 2)

Three independent logistic regressions (Spark MLlib `Pipeline`) estimate P(treatment | state),
using **lagged** features (`add_lagged_features`, one-hour shift) so the model only sees
information available *before* the treatment decision — this avoids peek-through bias.
Propensities are clipped to `[0.01, 0.99]` before inverting into IPTW weights; unclipped
weights routinely blow up to 100+ on confident predictions and destabilize Stage 3.

### Counterfactual simulation (Stage 3)

Fits one global linear transition model `next_state = A·state + B·action + bias + noise` via
OLS on a driver-side sample of ~20k transitions (`fit_transition`), then broadcasts `A`/`B`
to executors. Each of 5 named strategies (`CF_STRATEGIES`: fluid caps × vasopressor MAP
threshold) is rolled forward 72 hours × 50 Monte Carlo samples per stay, entirely in NumPy
inside `mapPartitions` — deliberately avoiding per-row UDF/JVM↔Python overhead for this
tight inner loop. `best_strategy`/`cf_survival_bonus` per stay (vs. `standard_care`) feed
directly into Stage 4's reward shaping.

### Federated SARSA(λ) (Stage 4)

Patients are partitioned by `icu_type` (MICU/SICU/CVICU/TSICU/NSICU) and each Spark partition
independently trains a tabular SARSA(λ) agent (`utils/rl_utils.py:sarsa_lambda_train`) on
replayed per-stay episodes, using **replacing** eligibility traces (more numerically stable
than accumulating, for tabular control). State space is a small hashed combination of 5
"driver" features (`_DRIVER_FEATURES`/`_DRIVER_BINS` in `rl_utils.py`) — kept deliberately
small (~6,300 states) so tabular Q-learning can converge in only 500 episode-replays per
partition. Action space is a 5×5 grid (`VASO_LEVELS` × `FLUID_LEVELS` = 25 actions).

After per-partition training, Q-tables are `collect()`-ed to the driver and combined via
`fedavg` (plain element-wise mean across ICU partitions) — this is the "federated" part: each
ICU trains locally, only the resulting Q-table (not raw patient data) crosses the
partition boundary. The result is pickled to `global_Q.pkl`. `stage4`/`stage5` both fall
back to `/tmp/sarsa_rl/` or `/tmp/results/` local paths via `shutil.which("hdfs")` checks when
the `hdfs` CLI isn't on `PATH`, so a `--master local[*]` smoke test can run without HDFS
entirely.

### Policy evaluation (Stage 5)

Joins SOFA + counterfactual + propensity tables, computes π*'s greedy action per state from
the Stage 4 Q-table, and compares against the clinician's actual (discretized) action to get
an agreement rate. This agreement rate is then used as a crude "weight" for an off-policy
("CF-IS") variance-reduction estimate vs. standard IPTW importance sampling, plus an IPTW-
reweighted mortality estimate. All 11 metrics land in one long-format CSV
(`evaluation_report.csv`); see `PIPELINE_RESULTS.md` (repo parent dir) for an example report
and how to interpret each metric.

### Reward shaping

`utils/rl_utils.py:compute_reward` is shared by both Stage 4 (training) and Stage 5
(evaluation) — keep it in sync if you change reward weights, since a mismatch silently makes
Stage 5's evaluation inconsistent with what Stage 4 actually optimized for. Terminal reward
(±10 survival bonus) is only added on the last (state, action) pair of each stay's
trajectory, not per-step.

## Conventions worth knowing

- Spark sessions always pin `spark.sql.session.timeZone=UTC` — needed because `chart_hour`
  timestamps drift across tz boundaries when CSV → Parquet round-trips otherwise.
- Stage scripts insert their own directory onto `sys.path` (`HERE = Path(__file__).resolve().parent`)
  so `from utils import ...` works whether or not `--py-files` was used.
- Output partitioning is by `icu_type` (5 partitions), not `subject_id`/`stay_id` — the
  latter would produce 500+ tiny Parquet files, which is worse for HDFS block utilization
  and defeats Stage 4's per-ICU `mapPartitions` training.
