@echo off
echo Creating HDFS directories for BDS pipeline...

docker exec namenode hdfs dfs -mkdir -p /sepsis
docker exec namenode hdfs dfs -mkdir -p /sepsis/raw
docker exec namenode hdfs dfs -mkdir -p /sepsis/sofa
docker exec namenode hdfs dfs -mkdir -p /sepsis/propensity
docker exec namenode hdfs dfs -mkdir -p /sepsis/cf_outcomes
docker exec namenode hdfs dfs -mkdir -p /sepsis/policy
docker exec namenode hdfs dfs -mkdir -p /sepsis/results

docker exec namenode hdfs dfs -chmod -R 755 /sepsis

echo HDFS directories created successfully!
docker exec namenode hdfs dfs -ls /sepsis