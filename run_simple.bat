@echo off
echo =========================================================
echo  BDS Pipeline - Simplified Docker Runner
echo =========================================================

set MINI_FLAG=
if "%1"=="--mini" (
    echo Running MINI mode (500 patients)
    set MINI_FLAG=--mini
) else (
    echo Running FULL mode (5000 patients)
)

echo.
echo Building simplified Docker image (no Hadoop download)...
echo This will show live progress:
echo.
docker build --progress=plain -f Dockerfile.simple -t bds-simple .

echo.
echo Running pipeline...
docker run -it --network docker-hadoop_default ^
  --name bds-run ^
  -e HDFS_ROOT=hdfs://namenode:9000/sepsis ^
  -v /tmp/mimic_export:/tmp/mimic_export ^
  -v /tmp/sarsa_rl:/tmp/sarsa_rl ^
  -v /tmp/results:/tmp/results ^
  --entrypoint /bin/bash ^
  bds-simple ^
  -c "python extract_mimic.py %MINI_FLAG% && python stage1_sofa_scoring.py && python stage2_propensity.py && python stage3_counterfactual.py && python stage4_sarsa_rl.py && python stage5_evaluation.py"

echo.
echo Pipeline completed!

REM Remove old results
rmdir /s /q "%USERPROFILE%\Desktop\BDS\results" 2>nul

echo.
echo Copying results...
mkdir "%USERPROFILE%\Desktop\BDS\results"

docker cp bds-run:/tmp/results/evaluation_report.csv "%USERPROFILE%\Desktop\BDS\results\" 2>nul
docker cp bds-run:/tmp/sarsa_rl/global_Q.pkl "%USERPROFILE%\Desktop\BDS\results\" 2>nul
docker cp bds-run:/tmp/mimic_export "%USERPROFILE%\Desktop\BDS\results\" 2>nul

echo.
echo Results saved to: %USERPROFILE%\Desktop\BDS\results
echo.
dir "%USERPROFILE%\Desktop\BDS\results"
echo.
explorer "%USERPROFILE%\Desktop\BDS\results"

REM Clean up
docker rm bds-run >nul 2>&1