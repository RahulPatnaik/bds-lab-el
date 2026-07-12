#!/usr/bin/env bash
# ============================================================================
# DistCF-SOFA — Environment Setup
# ----------------------------------------------------------------------------
# Adapted for the HOST this was run on:
#   - Ubuntu 24.04 LTS (keep as-is)
#   - OpenJDK 17    at /usr/lib/jvm/java-1.17.0-openjdk-amd64   (keep as-is)
#   - Hadoop 3.4.1  at ~/hadoop-3.4.1                            (keep as-is)
#   - Miniconda     at ~/miniconda3                              (keep as-is)
#
# Uses a dedicated conda env 'distcf' with Python 3.12 for PySpark workers.
#
# This script is IDEMPOTENT and NON-DESTRUCTIVE:
#   * It does NOT reformat HDFS (your cluster has data)
#   * It does NOT restart daemons (they are already up)
#   * It does NOT install a second Hadoop
#   * It only prepares the conda env + HDFS dirs needed by the pipeline
# ============================================================================
set -euo pipefail

# ---------- config ---------------------------------------------------------
CONDA_ENV_NAME="${CONDA_ENV_NAME:-distcf}"
HDFS_ROOT="/sepsis"
HDFS_SUBDIRS=(raw sofa propensity cf_outcomes policy results)

# ---------- 1. sanity-check the existing environment -----------------------
echo "=== [1/4] Verifying existing environment ==="

# Source conda's shell hook so `conda activate` works inside this script.
# (Interactive shells get this from ~/.bashrc; scripts do not.)
CONDA_SH="${HOME}/miniconda3/etc/profile.d/conda.sh"
[[ -f "${CONDA_SH}" ]] || { echo "ERROR: conda.sh not found at ${CONDA_SH}"; exit 1; }
# shellcheck source=/dev/null
source "${CONDA_SH}"

command -v conda  >/dev/null || { echo "ERROR: conda not on PATH"; exit 1; }
command -v java   >/dev/null || { echo "ERROR: java not found"; exit 1; }
command -v hadoop >/dev/null || { echo "ERROR: hadoop not on PATH"; exit 1; }
command -v hdfs   >/dev/null || { echo "ERROR: hdfs not on PATH"; exit 1; }

echo "  conda      : $(conda --version)"
echo "  java       : $(java -version 2>&1 | head -1)"
echo "  hadoop     : $(hadoop version | head -1)"
echo "  JAVA_HOME  : ${JAVA_HOME:-<unset>}"
echo "  HADOOP_HOME: ${HADOOP_HOME:-<unset>}"

# Hadoop must already be running — we are NOT starting daemons here
if ! jps | grep -q NameNode; then
    echo "ERROR: NameNode is not running. Start HDFS before running this script:"
    echo "       \$HADOOP_HOME/sbin/start-dfs.sh && \$HADOOP_HOME/sbin/start-yarn.sh"
    exit 1
fi
echo "  HDFS daemons running: OK"

# ---------- 2. create / refresh the conda env ------------------------------
echo ""
echo "=== [2/4] Conda env '${CONDA_ENV_NAME}' (Python 3.12) ==="

if conda env list | awk '{print $1}' | grep -qx "${CONDA_ENV_NAME}"; then
    echo "  env '${CONDA_ENV_NAME}' exists — reusing"
else
    echo "  creating env '${CONDA_ENV_NAME}' with python=3.12"
    conda create -y -n "${CONDA_ENV_NAME}" python=3.12
fi

conda activate "${CONDA_ENV_NAME}"

CONDA_PREFIX_PATH="$(conda info --base)/envs/${CONDA_ENV_NAME}"
CONDA_PY="${CONDA_PREFIX_PATH}/bin/python"
echo "  python: $(${CONDA_PY} --version 2>&1)  [${CONDA_PY}]"

# Pin versions compatible with Spark 3.5.0 on Python 3.12.
# numpy<2 keeps pandas 2.1/2.2 stable; pyarrow 14 has cp312 wheels.
python -m pip install --quiet --upgrade pip wheel setuptools
python -m pip install --quiet \
    "pyspark==3.5.0"          \
    "pyarrow==14.0.0"         \
    "pandas>=2.1,<2.3"        \
    "numpy>=1.26,<2.0"        \
    "scipy>=1.11"             \
    "scikit-learn>=1.4"       \
    "psycopg2-binary>=2.9"

echo "  pip packages installed:"
python -m pip list --format=columns | grep -E "pyspark|pyarrow|pandas|numpy|scipy|scikit|psycopg" | sed 's/^/    /'

# ---------- 3. write the env-vars file Spark jobs will source --------------
echo ""
echo "=== [3/4] Writing env-vars file ==="

ENV_FILE="${CONDA_PREFIX_PATH}/distcf_env.sh"
cat > "${ENV_FILE}" <<EOF
# Source this file before running any DistCF-SOFA Spark job.
# It activates the conda env and pins PySpark workers to its python.
source "${HOME}/miniconda3/etc/profile.d/conda.sh"
conda activate ${CONDA_ENV_NAME}

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-1.17.0-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop-3.4.1}"
export PATH="\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH"
export PYSPARK_PYTHON="${CONDA_PY}"
export PYSPARK_DRIVER_PYTHON="${CONDA_PY}"
# Spark reads core-site.xml / hdfs-site.xml from here → lets hdfs://... URIs resolve
export HADOOP_CONF_DIR="\$HADOOP_HOME/etc/hadoop"
export YARN_CONF_DIR="\$HADOOP_HOME/etc/hadoop"

# Spark on Java 17 needs --add-opens (JEP 403 strong encapsulation)
export SPARK_SUBMIT_OPTS="--add-opens=java.base/java.lang=ALL-UNNAMED \
--add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
--add-opens=java.base/java.io=ALL-UNNAMED \
--add-opens=java.base/java.net=ALL-UNNAMED \
--add-opens=java.base/java.nio=ALL-UNNAMED \
--add-opens=java.base/java.util=ALL-UNNAMED \
--add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED \
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
--add-opens=java.base/sun.nio.cs=ALL-UNNAMED \
--add-opens=java.base/sun.security.action=ALL-UNNAMED \
--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
EOF

echo "  wrote ${ENV_FILE}"

# ---------- 4. create the HDFS layout --------------------------------------
echo ""
echo "=== [4/4] Creating HDFS directories under ${HDFS_ROOT}/ ==="

if hdfs dfs -test -d "${HDFS_ROOT}" 2>/dev/null; then
    echo "  ${HDFS_ROOT} already exists — keeping"
else
    hdfs dfs -mkdir "${HDFS_ROOT}"
    echo "  created ${HDFS_ROOT}"
fi

for d in "${HDFS_SUBDIRS[@]}"; do
    path="${HDFS_ROOT}/${d}"
    if hdfs dfs -test -d "${path}" 2>/dev/null; then
        echo "  ${path} exists"
    else
        hdfs dfs -mkdir "${path}"
        echo "  created ${path}"
    fi
done

# Keep /sepsis world-readable so YARN containers (running as user 'yarn')
# can still read synthetic CSVs and Parquet outputs.
hdfs dfs -chmod -R 755 "${HDFS_ROOT}"

echo ""
echo "=== DistCF-SOFA environment ready ==="
echo "    conda env : ${CONDA_ENV_NAME}  (${CONDA_PREFIX_PATH})"
echo "    env file  : ${ENV_FILE}"
echo "    HDFS root : hdfs://$(hdfs getconf -confKey fs.defaultFS 2>/dev/null | sed 's|hdfs://||')${HDFS_ROOT}"
echo ""
echo "Next step:"
echo "  source ${ENV_FILE} && bash run_pipeline.sh --mini"
