# Property Feed Pipeline

A Dockerized PySpark pipeline for processing property feed data.

## Requirements

- [Docker](https://docs.docker.com/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/install/)

## Project Structure

```
property_feed/
├── Dockerfile
├── docker-compose.yml
├── main.py
├── test_main.py
├── logger.py
├── requirements.txt
├── data/          # Input data (mounted read-only)
├── output/        # Pipeline output
└── logs/          # Application logs
```

## Stack

| Component | Version |
|-----------|---------|
| Java (Eclipse Temurin) | 21 (JDK) |
| Python | 3.11 |
| PySpark | see requirements.txt |
| Base OS | Ubuntu 22.04 (Jammy) |

## Usage

### Run the pipeline

```bash
docker compose up --build
```

The container will execute `main.py` and exit. Output files are written to `./output` and logs to `./logs`.

### Run tests

```bash
docker compose --profile test up --build test
```

Tests are run with `pytest` in verbose mode with short tracebacks.

### Rebuild without cache

```bash
docker compose build --no-cache
docker compose up
```

## Volumes

| Host path | Container path | Mode |
|-----------|---------------|------|
| `./data`  | `/app/data`   | read-only |
| `./output`| `/app/output` | read-write |
| `./logs`  | `/app/logs`   | read-write |

## Environment Variables

| Variable | Value |
|----------|-------|
| `JAVA_HOME` | `/opt/java/openjdk` |
| `SPARK_LOCAL_IP` | `127.0.0.1` |
| `PYTHONUNBUFFERED` | `1` |