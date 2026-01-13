# Airflow ETL: API → MinIO → Postgres → ClickHouse

End-to-end ETL pipeline built with Apache Airflow, demonstrating a typical Data Engineering workflow:
data ingestion from API, raw & staging layers in object storage, transformations in Postgres, and analytical storage in ClickHouse.

## Architecture
1. JSONPlaceholder API
2. Airflow DAG: api_to_minio_raw 
3. MinIO (raw layer)
4. Airflow DAG: raw_to_staging_csv 
5. MinIO (staging layer, CSV)
6. Airflow DAG: staging_to_postgres_stg_posts 
7. Postgres (staging tables)
8. Airflow DAG: mart_user_posts 
9. Postgres (mart / data warehouse)
10. Airflow DAG: mart_to_clickhouse 
11. ClickHouse (OLAP analytics)

## Technologies

* Apache Airflow 2.8
* Python
* MinIO (S3-compatible storage)
* PostgreSQL
* ClickHouse
* Docker / Docker Compose

## DAGs Overview

| DAG                             | Description                                                 |
| ------------------------------- | ----------------------------------------------------------- |
| `api_to_minio_raw`              | Extracts posts from public API and stores raw JSON in MinIO |
| `raw_to_staging_csv`            | Converts raw JSON into CSV (staging layer)                  |
| `staging_to_postgres_stg_posts` | Loads staging CSV into Postgres                             |
| `mart_user_posts`               | Builds daily aggregated mart in Postgres                    |
| `mart_to_clickhouse`            | Loads mart data into ClickHouse                             |
| `full_pipeline_daily`           | Orchestrator DAG running full pipeline end-to-end           |


## Data Model
### Postgres — staging
```
stg_posts (
  ds DATE,
  user_id INT,
  id INT,
  title TEXT,
  body TEXT
)
```

### Postgres — mart
```
mart_user_posts (
  ds DATE,
  user_id INT,
  posts_cnt INT
)
```

### ClickHouse — analytics
```
dwh.mart_user_posts (
  ds Date,
  user_id Int32,
  posts_cnt Int32
)
ENGINE = MergeTree
PARTITION BY ds
ORDER BY (ds, user_id)
```

## Example Queries
### Postgres — staging
```
SELECT ds, COUNT(*)
FROM stg_posts
GROUP BY ds
ORDER BY ds DESC;
```

### Example result:

| ds  |    count     |
| ------------- |:------------:|
| 2026-01-07      |      50      |



### Postgres — mart
```
SELECT *
FROM mart_user_posts
WHERE ds = '2026-01-07'
ORDER BY user_id;
```

### ClickHouse — analytics
```
SELECT ds, count()
FROM dwh.mart_user_posts
GROUP BY ds
ORDER BY ds DESC;
```

### Example result:

| 2026-01-07  |    5     |
| ------------- |:------------:|


### Running the Project
```
docker compose up -d
```

## Airflow UI:

http://localhost:8081


## MinIO Console:

http://localhost:9011

### Key Features

* Fully reproducible local environment via Docker

* Clear separation of raw / staging / mart layers

* Idempotent DAGs (safe re-runs per ds)

* Orchestrator DAG for full pipeline execution

* Integration with both OLTP (Postgres) and OLAP (ClickHouse) systems

## Author

**Maxim Nikitin**.   Aspiring Data Engineer

**Background:** Product / UX / Software Engineering