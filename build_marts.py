#!/usr/bin/env python3
"""
Построение аналитических витрин в Iceberg поверх nyc.taxi.yellow_trips_all.
Создаёт таблицы в namespace marts: daily_summary, by_pickup_zone, hourly_metrics (одноуровневая схема для совместимости с Trino).
Запуск: ./build_marts.sh  или  spark-submit ... build_marts.py
"""
import os
import sys

if "pyspark" not in sys.modules and "py4j" not in sys.modules:
    from pyspark.sql import SparkSession
else:
    from pyspark.sql import SparkSession

def main():
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
    iceberg_uri = os.environ.get("ICEBERG_URI", "http://localhost:8181/")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "admin")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "admin123456")

    builder = (
        SparkSession.builder
        .appName("Iceberg-NYC-Taxi-Marts")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.nyc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nyc.type", "rest")
        .config("spark.sql.catalog.nyc.uri", iceberg_uri.rstrip("/"))
        .config("spark.sql.catalog.nyc.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.nyc.s3.endpoint", minio_endpoint)
        .config("spark.sql.catalog.nyc.s3.access-key-id", access_key)
        .config("spark.sql.catalog.nyc.s3.secret-access-key", secret_key)
        .config("spark.sql.catalog.nyc.s3.path-style-access", "true")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.request.timeout", "60000")
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
        .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")
    )
    spark = builder.getOrCreate()

    # Исходная таблица
    spark.sql("USE nyc.taxi")
    # Проверяем наличие таблицы
    try:
        spark.table("nyc.taxi.yellow_trips_all").limit(1).count()
    except Exception as e:
        print("Таблица nyc.taxi.yellow_trips_all не найдена. Сначала выполните загрузку: ./load_minio_to_iceberg.sh")
        spark.stop()
        sys.exit(1)

    # Namespace для витрин (одноуровневый marts — Trino показывает схему iceberg.marts без кавычек)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS marts")

    # 1) Ежедневная сводка: дата, число поездок, сумма выручки, средний чек
    spark.sql("DROP TABLE IF EXISTS marts.daily_summary")
    spark.sql("""
        CREATE TABLE marts.daily_summary
        USING iceberg
        AS
        SELECT
            CAST(tpep_pickup_datetime AS DATE) AS trip_date,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(total_amount), 2) AS avg_fare
        FROM nyc.taxi.yellow_trips_all
        WHERE total_amount IS NOT NULL AND total_amount >= 0
        GROUP BY CAST(tpep_pickup_datetime AS DATE)
        ORDER BY trip_date
    """)
    print("Витрина marts.daily_summary создана.")

    # 2) Агрегаты по зоне посадки (PULocationID)
    spark.sql("DROP TABLE IF EXISTS marts.by_pickup_zone")
    spark.sql("""
        CREATE TABLE marts.by_pickup_zone
        USING iceberg
        AS
        SELECT
            PULocationID AS pickup_location_id,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_amount,
            ROUND(AVG(total_amount), 2) AS avg_amount
        FROM nyc.taxi.yellow_trips_all
        WHERE PULocationID IS NOT NULL AND total_amount IS NOT NULL AND total_amount >= 0
        GROUP BY PULocationID
        ORDER BY total_amount DESC
    """)
    print("Витрина marts.by_pickup_zone создана.")

    # 3) Агрегаты по часу: количество поездок, сумма total_amount, средняя длительность (минуты)
    spark.sql("DROP TABLE IF EXISTS marts.hourly_metrics")
    spark.sql("""
        CREATE TABLE marts.hourly_metrics
        USING iceberg
        PARTITIONED BY (hour_of_day)
        AS
        SELECT
            HOUR(tpep_pickup_datetime) AS hour_of_day,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_amount,
            ROUND(AVG(
                CASE
                    WHEN tpep_dropoff_datetime IS NOT NULL AND tpep_pickup_datetime IS NOT NULL
                    THEN (UNIX_TIMESTAMP(tpep_dropoff_datetime) - UNIX_TIMESTAMP(tpep_pickup_datetime)) / 60.0
                    ELSE NULL
                END
            ), 2) AS avg_duration_minutes
        FROM nyc.taxi.yellow_trips_all
        WHERE total_amount IS NOT NULL AND total_amount >= 0
        GROUP BY HOUR(tpep_pickup_datetime)
        ORDER BY hour_of_day
    """)
    print("Витрина marts.hourly_metrics создана.")

    print("Все витрины построены в marts.")
    spark.stop()

if __name__ == "__main__":
    main()
