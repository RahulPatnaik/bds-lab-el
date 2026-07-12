@echo off
setlocal enabledelayedexpansion

echo =========================================================
echo  BDS Pipeline Runner for Windows with Docker HDFS
echo =========================================================

REM Check for --mini flag
set MINI_MODE=0
set MINI_FLAG=
if "%1"=="--mini" (
    set MINI_MODE=1
    set MINI_FLAG=--mini
)

if %MINI_MODE%==1 (
    echo Running in MINI mode (500 patients, ~3-5 minutes)
    set N_PATIENTS=500
    set N_MC_ROLLOUTS=10
) else (
    echo Running in FULL mode (5000 patients, ~20-30 minutes)
    set N_PATIENTS=5000
    set N_MC_ROLLOUTS=50
)

echo.
echo Configuration:
echo   - Patients: %N_PATIENTS%
echo   - MC Rollouts: %N_MC_ROLLOUTS%
echo   - HDFS: localhost:9000
echo.
echo Press Ctrl+C to cancel, or any key to continue...
pause >nul

REM Generate synthetic data first
echo.
echo =========================================================
echo [Stage 0/6] DATA GENERATION
echo =========================================================
echo   Generating synthetic MIMIC-IV ICU patient data...
echo   This creates: sepsis cohort, hourly vitals, treatments
echo.
python extract_mimic.py %MINI_FLAG% --n-patients %N_PATIENTS%
if errorlevel 1 goto error

echo.
echo =========================================================
echo [Stage 1/6] SOFA SCORING
echo =========================================================
echo   Computing Sequential Organ Failure Assessment scores
echo   Processing %N_PATIENTS% patients...
echo.
python stage1_sofa_scoring.py
if errorlevel 1 goto error

echo.
echo =========================================================
echo [Stage 2/6] PROPENSITY MODELS
echo =========================================================
echo   Training treatment propensity models
echo   Building IPTW weights for causal inference...
echo.
python stage2_propensity.py
if errorlevel 1 goto error

echo.
echo =========================================================
echo [Stage 3/6] COUNTERFACTUAL SIMULATION
echo =========================================================
echo   Simulating %N_MC_ROLLOUTS% Monte Carlo rollouts
echo   Testing 5 treatment strategies per patient...
echo.
python stage3_counterfactual.py --n-mc-rollouts %N_MC_ROLLOUTS%
if errorlevel 1 goto error

echo.
echo =========================================================
echo [Stage 4/6] FEDERATED RL TRAINING
echo =========================================================
echo   Training SARSA-lambda agents per ICU type
echo   Performing federated aggregation...
echo.
python stage4_sarsa_rl.py
if errorlevel 1 goto error

echo.
echo =========================================================
echo [Stage 5/6] POLICY EVALUATION
echo =========================================================
echo   Evaluating learned policy performance
echo   Computing mortality reduction and AUC metrics...
echo.
python stage5_evaluation.py
if errorlevel 1 goto error

echo.
echo =========================================================
echo  PIPELINE COMPLETED SUCCESSFULLY!
echo =========================================================
echo.
echo Check the final metrics above for:
echo   - Policy value improvement
echo   - Mortality reduction
echo   - Action agreement rate
echo   - Sepsis onset AUC
echo.
goto end

:error
echo.
echo =========================================================
echo  ERROR: Pipeline failed at the stage above
echo =========================================================
echo.
echo Troubleshooting:
echo   1. Check if HDFS is running: docker ps
echo   2. Verify Java is installed: java -version
echo   3. Check Python packages: pip list
echo   4. Look at error message above for details
echo.
exit /b 1

:end
