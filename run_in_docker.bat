@echo off
echo =========================================================
echo  Running BDS Pipeline INSIDE Docker
echo  (No Java/Hadoop needed on Windows!)
echo =========================================================

set MINI_FLAG=
if "%1"=="--mini" (
    echo Running MINI mode (500 patients)
    set MINI_FLAG=--mini
) else (
    echo Running FULL mode (5000 patients)
)

echo.
echo Building Docker container with all dependencies...
docker build -t bds-pipeline .

echo.
echo Running entire pipeline in Docker...
docker run --rm -it --network docker-hadoop_default ^
  -e HDFS_ROOT=hdfs://namenode:9000/sepsis ^
  bds-pipeline ^
  bash -c "python extract_mimic.py %MINI_FLAG% && python stage1_sofa_scoring.py && python stage2_propensity.py && python stage3_counterfactual.py && python stage4_sarsa_rl.py && python stage5_evaluation.py"

echo.
echo Pipeline completed!