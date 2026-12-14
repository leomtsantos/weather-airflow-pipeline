**English** | [Português (BR)](README.pt-BR.md)

# Weather Airflow Pipeline

A weather data pipeline using Python, Apache Airflow, PostgreSQL and Docker. It retrieves data from Open-Meteo, validates it and loads it into PostgreSQL through an Airflow DAG.

## Architecture

```text
Open-Meteo API → Airflow → Extract → Validate → Load → PostgreSQL
```

![Architecture](docs/architecture.png)

## Technologies and structure

Python, Airflow 3, PostgreSQL, Docker Compose, Open-Meteo API, Requests and psycopg2.

- `dags/weather_pipeline.py`: orchestration.
- `src/extract.py`, `src/validate.py`, `src/load.py`: pipeline stages.
- `sql/create_tables.sql`: database schema.
- `docker-compose.yml`, `requirements.txt`, `.env.example`: environment setup.

## Pipeline

Extraction collects city, temperature, humidity, wind speed and collection timestamp. Validation checks required fields, plausible temperatures, humidity between 0 and 100, and nonnegative wind speed. Invalid data raises an exception and prevents loading.

The PostgreSQL table `weather_data` uses a unique constraint on city and collected_at. Inserts use `ON CONFLICT (city, collected_at) DO NOTHING`.

```sql
CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    temperature NUMERIC,
    humidity NUMERIC,
    wind_speed NUMERIC,
    collected_at TIMESTAMPTZ NOT NULL,
    UNIQUE(city, collected_at)
);
```

## Orchestration and failure handling

The DAG runs daily with catchup disabled, two retries and a one-minute retry delay. Tasks run sequentially: extract, validate, load.

![Airflow DAG](docs/airflow-dag.png)

A controlled test with an invalid API URL verified retries, failure status and blocking of downstream tasks. Normal execution resumed after restoring the correct URL.

## Running locally

```powershell
git clone https://github.com/leomtsantos/weather-airflow-pipeline.git
cd weather-airflow-pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose config
docker compose up -d
docker ps
```

Open Airflow at http://localhost:8080 and locate `weather_pipeline`.

```powershell
docker exec -it weather_postgres psql -U postgres -d weather
```

```sql
SELECT * FROM weather_data ORDER BY collected_at DESC;
SELECT COUNT(*) FROM weather_data;
SELECT city, DATE(collected_at) AS date,
       AVG(temperature) AS avg_temperature,
       AVG(humidity) AS avg_humidity
FROM weather_data
GROUP BY city, DATE(collected_at)
ORDER BY date DESC;
```

![PostgreSQL results](docs/postgres-result.png)

Docker volumes preserve database contents across container restarts. Running `docker compose down -v` removes volumes and may delete data.

## Troubleshooting

The scheduler initially could not reach the execution API. The internal URL was configured using the Docker service name: `http://airflow-api-server:8080/execution/`. A shared JWT secret resolved an internal authentication error. Production secrets should be supplied through environment variables or secret management tools, not committed to the repository.

## Validation and next steps

Documented validation covers API consumption, quality checks, database loading, orchestration, persistence, retries, downstream blocking, recovery and SQL aggregation. Potential improvements include multiple cities, automated tests, dashboards, monitoring, CI/CD, secret management and additional transformations.
