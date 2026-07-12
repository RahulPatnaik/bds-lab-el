@echo off
echo Quick Pipeline Run
echo ==================

echo 1. Generating data...
python extract_mimic.py --mini

echo.
echo 2. Uploading to HDFS correctly...
docker cp C:\tmp\mimic_export\sepsis_cohort.csv namenode:/tmp/
docker cp C:\tmp\mimic_export\hourly_vitals.csv namenode:/tmp/
docker cp C:\tmp\mimic_export\treatments.csv namenode:/tmp/

docker exec namenode hdfs dfs -mkdir -p /sepsis/raw
docker exec namenode hdfs dfs -put -f /tmp/sepsis_cohort.csv /sepsis/raw/
docker exec namenode hdfs dfs -put -f /tmp/hourly_vitals.csv /sepsis/raw/
docker exec namenode hdfs dfs -put -f /tmp/treatments.csv /sepsis/raw/

echo.
echo 3. Running pipeline...
docker run --rm -it --network docker-hadoop_default ^
  -e HDFS_ROOT=hdfs://namenode:9000/sepsis ^
  --entrypoint /bin/bash ^
  bds-simple ^
  -c "python stage1_sofa_scoring.py && python stage2_propensity.py && python stage3_counterfactual.py && python stage4_sarsa_rl.py && python stage5_evaluation.py"

echo Done!