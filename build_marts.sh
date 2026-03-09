#!/usr/bin/env bash
# Построение аналитических витрин в Iceberg (nyc.marts.*).
# Требования: Spark 3.5 или 4.x, Java, таблица nyc.taxi.yellow_trips_all уже загружена.
# Запуск: ./build_marts.sh

set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

export RUN_LOCAL="${RUN_LOCAL:-1}"
export MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://localhost:9000}"
export ICEBERG_URI="${ICEBERG_URI:-http://localhost:8181/}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-admin}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-admin123456}"
export AWS_REGION="${AWS_REGION:-us-east-1}"

ICEBERG_PACKAGE="org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0"
ICEBERG_AWS_PACKAGE="org.apache.iceberg:iceberg-aws-bundle:1.10.0"
HADOOP_AWS_PACKAGE="org.apache.hadoop:hadoop-aws:3.3.4"

echo "Построение витрин Iceberg (nyc.marts)..."
spark-submit \
  --packages "$ICEBERG_PACKAGE,$ICEBERG_AWS_PACKAGE,$HADOOP_AWS_PACKAGE" \
  --conf "spark.driver.extraJavaOptions=-Dcom.amazonaws.services.s3.enableV4=true -Daws.region=$AWS_REGION" \
  --conf "spark.executor.extraJavaOptions=-Dcom.amazonaws.services.s3.enableV4=true -Daws.region=$AWS_REGION" \
  --conf "spark.executorEnv.AWS_REGION=$AWS_REGION" \
  --conf "spark.hadoop.fs.s3a.threads.keepalivetime=60" \
  --conf "spark.hadoop.fs.s3a.multipart.purge.age=86400" \
  --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider" \
  build_marts.py
echo "Готово."
