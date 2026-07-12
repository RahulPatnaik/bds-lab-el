@echo off
echo =========================================================
echo  BDS Pipeline - Version 2 (Works with Docker HDFS)
echo =========================================================

set MINI_FLAG=
if "%1"=="--mini" (
    echo Running MINI mode (500 patients)
    set MINI_FLAG=--mini
) else (
    echo Running FULL mode (5000 patients)
)

echo.
echo Step 1: Generate synthetic data locally...
python extract_mimic.py %MINI_FLAG%

echo.
echo Step 2: Upload data to HDFS using namenode container...
docker exec namenode hdfs dfs -mkdir -p /sepsis/raw
docker exec -i namenode hdfs dfs -put -f - /sepsis/raw/sepsis_cohort.csv < C:\tmp\mimic_export\sepsis_cohort.csv
docker exec -i namenode hdfs dfs -put -f - /sepsis/raw/hourly_vitals.csv < C:\tmp\mimic_export\hourly_vitals.csv
docker exec -i namenode hdfs dfs -put -f - /sepsis/raw/treatments.csv < C:\tmp\mimic_export\treatments.csv

echo.
echo Step 3: Run pipeline stages in Docker...
docker run --rm -it --network docker-hadoop_default ^
  -e HDFS_ROOT=hdfs://namenode:9000/sepsis ^
  --entrypoint /bin/bash ^
  bds-simple ^
  -c "python stage1_sofa_scoring.py && python stage2_propensity.py && python stage3_counterfactual.py && python stage4_sarsa_rl.py && python stage5_evaluation.py"

echo.
echo Pipeline completed!