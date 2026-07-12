#!/usr/bin/env bash
# ============================================================================
# DistCF-SOFA — Full Pipeline Runner
# ----------------------------------------------------------------------------
# Usage:
#     bash run_pipeline.sh                 # full cohort (5000 synthetic patients)
#     bash run_pipeline.sh --mini          # fast mode (500 patients)
#     bash run_pipeline.sh --skip-extract  # reuse HDFS /sepsis/raw/*.csv
#
# Flags combine freely:  bash run_pipeline.sh --mini --skip-extract
# ============================================================================
set -euo pipefail

# ---- parse flags ----------------------------------------------------------
MINI_FLAG=""
SKIP_EXTRACT=0
for arg in "$@"; do
    case "$arg" in
        --mini)          MINI_FLAG="--mini" ;;
        --skip-extract)  SKIP_EXTRACT=1 ;;
        *) echo "Unknown flag: $arg"; exit 2 ;;
    esac
done

# ---- project-local paths --------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${HERE}"

# Source the distcf env file produced by setup_distcf_env.sh
ENV_FILE="${HOME}/miniconda3/envs/distcf/distcf_env.sh"
[[ -f "${ENV_FILE}" ]] || { echo "ERROR: ${ENV_FILE} missing — run setup_distcf_env.sh first"; exit 1; }
# shellcheck source=/dev/null
source "${ENV_FILE}"

# Every stage ships these support files to Spark workers
PY_FILES="utils/sofa_udfs.py,utils/hdfs_io.py,utils/__init__.py,utils/rl_utils.py"

# spark-submit defaults — local[2] works cleanly on a laptop single-node YARN.
# Switch --master to yarn for a real cluster run; --num-executors etc are
# no-ops under local master.
SPARK_SUBMIT=(
    spark-submit
    --master 'local[2]'
    --driver-memory 3G
    --conf spark.sql.session.timeZone=UTC
    --py-files "${PY_FILES}"
)

echo "============================================================"
echo "  DistCF-SOFA pipeline  (mini=${MINI_FLAG:-0}  skip-extract=${SKIP_EXTRACT})"
echo "============================================================"

# ---- 1. extract ----------------------------------------------------------
if [[ "${SKIP_EXTRACT}" -eq 0 ]]; then
    echo ""
    echo "[1/6] extract_mimic.py"
    python extract_mimic.py ${MINI_FLAG}
else
    echo "[1/6] skipped — reusing /sepsis/raw/*.csv"
fi

# ---- 2–6. Spark stages ---------------------------------------------------
for stage in \
    "stage1_sofa_scoring.py"     \
    "stage2_propensity.py"       \
    "stage3_counterfactual.py"   \
    "stage4_sarsa_rl.py"         \
    "stage5_evaluation.py"
do
    echo ""
    echo "[$(($(echo "$stage" | grep -oP '[0-9]') + 1))/6] ${stage}"
    "${SPARK_SUBMIT[@]}" "${stage}"
done

# ---- final report --------------------------------------------------------
echo ""
echo "============================================================"
echo "  DistCF-SOFA COMPLETE"
echo "============================================================"
echo "Results: hdfs:///sepsis/results/evaluation_report.csv"
hdfs dfs -cat /sepsis/results/evaluation_report.csv
