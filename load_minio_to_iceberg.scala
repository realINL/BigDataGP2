// Загрузка данных NYC Taxi из MinIO в Iceberg (запуск из spark-shell с теми же --packages, что в load_minio_to_iceberg.sh)
// В spark-shell перед выполнением задайте конфиг так же, как в load_minio_to_iceberg.py, затем:
// :load load_minio_to_iceberg.scala

val minioEndpoint = sys.env.getOrElse("MINIO_ENDPOINT", "http://localhost:9000")
val icebergUri = sys.env.getOrElse("ICEBERG_URI", "http://localhost:8181/")
val bucket = sys.env.getOrElse("MINIO_BUCKET", "nyc-taxi-data-2025")
val accessKey = sys.env.getOrElse("AWS_ACCESS_KEY_ID", "admin")
val secretKey = sys.env.getOrElse("AWS_SECRET_ACCESS_KEY", "admin123456")

spark.conf.set("spark.sql.catalog.nyc", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set("spark.sql.catalog.nyc.type", "rest")
spark.conf.set("spark.sql.catalog.nyc.uri", icebergUri.stripSuffix("/"))
spark.conf.set("spark.hadoop.fs.s3a.endpoint", minioEndpoint)
spark.conf.set("spark.hadoop.fs.s3a.access.key", accessKey)
spark.conf.set("spark.hadoop.fs.s3a.secret.key", secretKey)
spark.conf.set("spark.hadoop.fs.s3a.path.style.access", "true")

val basePath = s"s3a://$bucket/raw/yellow/"
println(s"Чтение Parquet из $basePath")
val df = spark.read.parquet(basePath)
val total = df.count()
println(s"Прочитано строк: $total")
if (total == 0) {
  println("Нет данных. Загрузите данные в MinIO (data_setup.py).")
} else {
  spark.sql("CREATE NAMESPACE IF NOT EXISTS nyc.taxi")
  spark.sql("DROP TABLE IF EXISTS nyc.taxi.yellow_trips_all")
  df.writeTo("nyc.taxi.yellow_trips_all").using("iceberg").create()
  println("Таблица nyc.taxi.yellow_trips_all создана в Iceberg.")
}
