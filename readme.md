# Data Lakehouse: NYC Taxi

Стек: **MinIO (S3)** → загрузка AS IS → **Iceberg** (REST catalog) → **Spark** / **Trino** → аналитические витрины.

## Запуск стека

```bash
docker-compose up -d
```

- **MinIO**: http://localhost:9001 — логин `admin`, пароль `admin123456`
- **Iceberg REST**: http://localhost:8181 (каталог: `s3://nyc-taxi-data-2025/iceberg/`)
- **Hive Metastore**: порт 9083 (thrift)
- **Trino**: http://localhost:8080 (запросы к Iceberg и Hive)
- **PostgreSQL** (для Hive): порт 5432, БД `metastore`, пользователь `hive`

Данные NYC Taxi должны быть в MinIO (bucket `nyc-taxi-data-2025`). Если нет — см. раздел «Загрузка в S3 MinIO AS IS».

## Загрузка данных в S3 MinIO AS IS

Загрузка выполняется скриптом `data_setup.py`: скачивание Parquet с NYC TLC и выгрузка в MinIO без преобразований.

```bash
python data_setup.py
```

В интерактивном меню можно:
- проверить доступность данных за 2025 или 2024;
- загрузить все доступные данные за 2025;
- загрузить данные за 2024 (yellow taxi, ~1.5 ГБ) для выполнения требования объёма >1 ГБ;
- задать год, месяцы и тип такси вручную.

Данные попадают в `s3://nyc-taxi-data-2025/raw/{yellow|green|...}/year=.../month=.../`.

## Требования для Spark (загрузка в Iceberg и витрины)

**Java (JRE или JDK)** — PySpark не запустится без неё. На macOS:

```bash
brew install openjdk@17
```

В `~/.zshrc` (или перезапустите терминал):

```bash
export JAVA_HOME=$(/usr/libexec/java_home 2>/dev/null || echo "/opt/homebrew/opt/openjdk@17")
```

Либо установите [Eclipse Temurin](https://adoptium.net/) и укажите `JAVA_HOME` на папку JDK.

## Загрузка данных в Iceberg движком Spark

Загрузка выполняется движком **Spark**: чтение Parquet из MinIO (`s3a://nyc-taxi-data-2025/raw/yellow/`) и создание таблицы Iceberg `nyc.taxi.yellow_trips_all` через каталог Iceberg REST.

**Рекомендуемый способ:**

```bash
export RUN_LOCAL=1
./load_minio_to_iceberg.sh
```

Скрипт запускает `spark-submit` с пакетами Iceberg и Hadoop AWS и выполняет `load_minio_to_iceberg.py`. Для **Spark 4.x** используется `iceberg-spark-runtime-4.0_2.13:1.10.0`; для Spark 3.5 в скрипте можно переключить на `iceberg-spark-runtime-3.5_2.12:1.4.3`.

Переменные окружения (по умолчанию при `RUN_LOCAL=1`): MinIO — `http://localhost:9000`, Iceberg REST — `http://localhost:8181/`. Иначе задайте `MINIO_ENDPOINT` и `ICEBERG_URI`.

После загрузки таблица доступна в каталоге Iceberg: `nyc.taxi.yellow_trips_all`. Её можно запрашивать через Trino (каталог `iceberg`) или Spark.

## Аналитические витрины

Витрины строятся поверх таблицы Iceberg `nyc.taxi.yellow_trips_all` и записываются в тот же каталог Iceberg (схема `marts`).

**Построение витрин:**

```bash
export RUN_LOCAL=1
./build_marts.sh
```

Либо через Spark напрямую:

```bash
spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0,org.apache.hadoop:hadoop-aws:3.3.4 build_marts.py
```

**Таблицы витрин (в Trino: каталог `iceberg`, схема `marts`):**

| Витрина | Описание |
|--------|----------|
| `marts.daily_summary` | Ежедневная сводка: дата, число поездок, сумма выручки, средний чек |
| `marts.by_pickup_zone` | Агрегаты по зоне посадки (PULocationID): поездки, сумма оплат |
| `marts.hourly_metrics` | Агрегаты по часу: количество поездок, сумма total_amount, средняя длительность |

**Примеры запросов (Trino):**

```sql
SHOW TABLES FROM iceberg.marts;
SELECT * FROM iceberg.marts.daily_summary ORDER BY trip_date DESC LIMIT 10;
SELECT * FROM iceberg.marts.by_pickup_zone ORDER BY total_amount DESC LIMIT 20;
SELECT * FROM iceberg.marts.hourly_metrics WHERE hour_of_day = 18 ORDER BY trip_count DESC LIMIT 10;
```

## Запросы через Trino

После `docker-compose up -d` Trino доступен на http://localhost:8080. Подключение по JDBC или через CLI.

Каталог **iceberg**: таблицы из Iceberg REST (в т.ч. `nyc.taxi.yellow_trips_all` и витрины в схеме `marts`: `iceberg.marts.daily_summary` и др.).

Каталог **hive**: таблицы из Hive Metastore (если созданы).

Пример:

```sql
USE iceberg.nyc.taxi;
SELECT COUNT(*) FROM yellow_trips_all;
```
