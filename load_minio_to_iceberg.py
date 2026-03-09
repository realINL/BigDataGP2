#!/usr/bin/env python3
"""
Загрузка данных NYC Taxi из MinIO (S3) в таблицу Apache Iceberg.
Запуск: ./load_minio_to_iceberg.sh  или  spark-submit ... load_minio_to_iceberg.py
"""
import os
import sys

# Минимальная проверка: Spark должен быть передан извне (spark-submit)
if "pyspark" not in sys.modules and "py4j" not in sys.modules:
    from pyspark.sql import SparkSession
else:
    from pyspark.sql import SparkSession

def main():
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
    iceberg_uri = os.environ.get("ICEBERG_URI", "http://localhost:8181/")
    bucket = os.environ.get("MINIO_BUCKET", "nyc-taxi-data-2025")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "admin")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "admin123456")

    builder = (
        SparkSession.builder
        .appName("MinIO-to-Iceberg-NYC-Taxi")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.nyc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nyc.type", "rest")
        .config("spark.sql.catalog.nyc.uri", iceberg_uri.rstrip("/"))
        .config("spark.sql.catalog.nyc.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.nyc.s3.endpoint", minio_endpoint)
        .config("spark.sql.catalog.nyc.s3.access-key-id", access_key)
        .config("spark.sql.catalog.nyc.s3.secret-access-key", secret_key)
        .config("spark.sql.catalog.nyc.s3.path-style-access", "true")
        # Чтение из MinIO через S3A для исходных Parquet
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Провайдер из конфига (access/secret key). Spark 4 по умолчанию подставляет AWS SDK v2 — его нет в hadoop-aws 3.3.4
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # Все таймауты/длительности S3A в миллисекундах (Hadoop ожидает число, Spark 4.x может подставлять "60s")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.request.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.acquisition.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.idle.time", "60000")
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
        .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")
    )

    spark = builder.getOrCreate()

    # Путь к parquet в MinIO: raw/yellow/year=2025/month=...
    base_path = f"s3a://{bucket}/raw/yellow/"
    print(f"Чтение Parquet из {base_path}")

    df = spark.read.parquet(base_path)
    total = df.count()
    print(f"Прочитано строк: {total}")

    if total == 0:
        print("Нет данных для записи. Убедитесь, что в MinIO загружены данные (data_setup.py).")
        spark.stop()
        sys.exit(1)

    # Создаём namespace и таблицу в Iceberg (каталог nyc пишет в warehouse в том же bucket)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nyc.taxi")
    spark.sql("DROP TABLE IF EXISTS nyc.taxi.yellow_trips_all")
    df.writeTo("nyc.taxi.yellow_trips_all").using("iceberg").create()
    print("Таблица nyc.taxi.yellow_trips_all создана в Iceberg.")

    spark.stop()

if __name__ == "__main__":
    main()
