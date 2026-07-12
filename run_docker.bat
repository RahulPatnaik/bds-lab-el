@echo off
echo =========================================================
echo  BDS Pipeline - Docker Runner
echo =========================================================

REM Check for --mini flag
set MINI_MODE=0
set MINI_FLAG=
set CF_ARGS=
if "%1"=="--mini" (
    set MINI_MODE=1
    set MINI_FLAG=--mini
    set CF_ARGS=--n-mc-rollouts 10
    echo Running MINI mode (500 patients, 10 rollouts)
) else (
    set CF_ARGS=--n-mc-rollouts 50
    echo Running FULL mode (5000 patients, 50 rollouts)
)

echo.
echo Building Docker image...
docker build -t bds-pipeline .

echo.
echo Creating HDFS directories...
docker run --rm --network docker-hadoop_default ^
    bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8 ^
    bash -c "hdfs dfs -mkdir -p hdfs://namenode:9000/sepsis && hdfs dfs -mkdir -p hdfs://namenode:9000/sepsis/raw && hdfs dfs -mkdir -p hdfs://namenode:9000/sepsis/sofa && hdfs dfs -mkdir -p hdfs://namenode:9000/sepsis/propensity && hdfs dfs -mkdir -p hdfs://namenode:9000/sepsis/cf_outcomes && hdfs dfs -mkdir -p hdfs://namenode:9000/sepsis/policy && hdfs dfs -mkdir -p hdfs://namenode:9000/sepsis/results && hdfs dfs -chmod -R 755 hdfs://namenode:9000/sepsis"

echo.
echo [Stage 0/5] Extract / Generate data...
docker run --rm --network docker-hadoop_default -e HDFS_ROOT=hdfs://namenode:9000/sepsis bds-pipeline extract_mimic.py %MINI_FLAG%

echo.
echo [Stage 1/5] SOFA Scoring...
docker run --rm --network docker-hadoop_default -e HDFS_ROOT=hdfs://namenode:9000/sepsis bds-pipeline stage1_sofa_scoring.py

echo.
echo [Stage 2/5] Propensity Models...
docker run --rm --network docker-hadoop_default -e HDFS_ROOT=hdfs://namenode:9000/sepsis bds-pipeline stage2_propensity.py

echo.
echo [Stage 3/5] Counterfactual Simulation...
docker run --rm --network docker-hadoop_default -e HDFS_ROOT=hdfs://namenode:9000/sepsis bds-pipeline stage3_counterfactual.py %CF_ARGS%

echo.
echo [Stage 4/5] Federated RL Training...
docker run --rm --network docker-hadoop_default -e HDFS_ROOT=hdfs://namenode:9000/sepsis bds-pipeline stage4_sarsa_rl.py

echo.
echo [Stage 5/5] Policy Evaluation...
docker run --rm --network docker-hadoop_default -e HDFS_ROOT=hdfs://namenode:9000/sepsis bds-pipeline stage5_evaluation.py

echo.
echo =========================================================
echo  Pipeline completed!
echo =========================================================
