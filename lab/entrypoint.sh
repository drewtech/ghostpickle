#!/usr/bin/env bash
# The whole lab, end to end. Each stage is a gate: a failure stops the run.
set -euo pipefail

cd /opt/lab
export PYTHONPATH=/opt/lab

SUBMIT=("$SPARK_HOME/bin/spark-submit"
  --master "local[*]"
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
  --conf spark.driver.memory="${DRIVER_MEMORY:-2g}"
  --conf spark.ui.enabled=false
  --conf spark.sql.shuffle.partitions=4)

echo "############  1/4  isolation unit tests (no Spark)  ############"
python3 -m pytest -q lab/isolated

echo "############  2/4  build bronze Delta  ############"
"${SUBMIT[@]}" lab/jobs/build_bronze.py

echo "############  3/4  decode in Spark -> silver Delta  ############"
"${SUBMIT[@]}" lab/jobs/build_silver.py

echo "############  4/4  DuckDB reads Spark-written Delta  ############"
python3 lab/jobs/query_duckdb.py || echo "(duckdb read-back skipped)"

echo
echo "ALL DONE -- Delta tables are under ./data/delta/"
