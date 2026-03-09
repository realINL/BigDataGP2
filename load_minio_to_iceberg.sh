#!/usr/bin/env bash
# Загрузка данных NYC Taxi из MinIO (S3) в Iceberg движком Spark.
# Требования: Spark 3.5 или 4.x, Java (JAVA_HOME). Для Spark 4 используется iceberg-spark-runtime-4.0_2.13.
# Запуск: ./load_minio_to_iceberg.sh

set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

export RUN_LOCAL="${RUN_LOCAL:-1}"
export MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://localhost:9000}"
export ICEBERG_URI="${ICEBERG_URI:-http://localhost:8181/}"
export MINIO_BUCKET="${MINIO_BUCKET:-nyc-taxi-data-2025}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-admin}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-admin123456}"
# S3FileIO (AWS SDK v2) требует регион; для MinIO подойдёт любой (например us-east-1)
export AWS_REGION="${AWS_REGION:-us-east-1}"

# Iceberg: для Spark 4.x — runtime 4.0 (Scala 2.13); для Spark 3.5 — раскомментировать строку ниже
ICEBERG_PACKAGE="org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0"
# ICEBERG_PACKAGE="org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3"
ICEBERG_AWS_PACKAGE="org.apache.iceberg:iceberg-aws-bundle:1.10.0"
# 3.3.4 не подставляет "60s" в пул соединений (в 3.3.6+ бывает NumberFormatException со Spark 4)
HADOOP_AWS_PACKAGE="org.apache.hadoop:hadoop-aws:3.3.4"

echo "MINIO_ENDPOINT=$MINIO_ENDPOINT ICEBERG_URI=$ICEBERG_URI"
echo "Запуск spark-submit..."

# Перекрываем S3A-таймауты числом (мс): Spark 4 задаёт "60s"/"30s", hadoop-aws 3.3.6 ожидает число → NumberFormatException
S3A_OPTS="-Dfs.s3a.connection.establish.timeout=60000"
S3A_OPTS="$S3A_OPTS -Dfs.s3a.connection.timeout=60000"
S3A_OPTS="$S3A_OPTS -Dfs.s3a.connection.request.timeout=60000"
S3A_OPTS="$S3A_OPTS -Dfs.s3a.connection.acquisition.timeout=60000"
S3A_OPTS="$S3A_OPTS -Dfs.s3a.connection.idle.time=60000"
S3A_OPTS="$S3A_OPTS -Dfs.s3a.threads.keepalivetime=60"
S3A_OPTS="$S3A_OPTS -Dfs.s3a.multipart.purge.age=86400"
JAVA_OPTS="-Dcom.amazonaws.services.s3.enableV4=true -Daws.region=$AWS_REGION $S3A_OPTS"
spark-submit \
  --driver-memory 4g \
  --executor-memory 4g \
  --packages "$ICEBERG_PACKAGE,$ICEBERG_AWS_PACKAGE,$HADOOP_AWS_PACKAGE" \
  --conf "spark.driver.extraJavaOptions=$JAVA_OPTS" \
  --conf "spark.executor.extraJavaOptions=$JAVA_OPTS" \
  --conf "spark.executorEnv.AWS_REGION=$AWS_REGION" \
  --conf "spark.hadoop.fs.s3a.connection.establish.timeout=60000" \
  --conf "spark.hadoop.fs.s3a.connection.timeout=60000" \
  --conf "spark.hadoop.fs.s3a.connection.request.timeout=60000" \
  --conf "spark.hadoop.fs.s3a.connection.acquisition.timeout=60000" \
  --conf "spark.hadoop.fs.s3a.connection.idle.time=60000" \
  --conf "spark.hadoop.fs.s3a.threads.keepalivetime=60" \
  --conf "spark.hadoop.fs.s3a.multipart.purge.age=86400" \
  --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider" \
  load_minio_to_iceberg.py

echo "Готово."
