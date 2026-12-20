# IRADS - Local Setup and Testing Guide

## 1. Prerequisites

The portfolio extension was verified using:

- Windows and PowerShell
- Python 3.10.11
- Node.js 24.19.0
- npm 11.17.0
- Git
- Docker Desktop with Docker Compose

The following instructions describe a fresh local setup.
Do not repeat initialization on an existing environment.

Fresh-installation reproducibility has not yet been
independently verified.

## 2. Backend Environment

From the repository root, enter the backend directory:

    cd irads-backend

Create the backend virtual environment:

    py -3.10 -m venv .venv

Install the tested dependency snapshot:

    .\.venv\Scripts\python.exe -m pip install -r requirements-portfolio.txt

Check dependency consistency:

    .\.venv\Scripts\python.exe -m pip check

## 3. Environment Configuration

For a fresh installation only, copy the environment template:

    Copy-Item .env.portfolio.example .env

Do not overwrite an existing populated environment file.

Generate independent random secrets for PostgreSQL,
Redis and JWT authentication.

The following command generates a suitable random value:

    .\.venv\Scripts\python.exe -c "import secrets; print(secrets.token_hex(32))"

Generate separate values for each service.

POSTGRES_PASSWORD and DB_PASSWORD must match.

Replace every REPLACE_ME placeholder before starting services.

Keep the following isolation settings:

    DB_HOST=127.0.0.1
    DB_PORT=15433
    DB_NAME=irads_portfolio
    DB_USER=irads_local
    KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092
    KAFKA_TOPIC=raw_anomaly_events
    KAFKA_DLQ_TOPIC=raw_anomaly_events_dlq
    KAFKA_GROUP_ID=irads-portfolio-consumer
    REDIS_HOST=127.0.0.1
    REDIS_PORT=16379
    IRADS_ENABLE_RAW_ENDPOINT=false

Never commit the populated .env file.

## 4. Start Isolated Infrastructure

From irads-backend, start the portfolio services:

    docker compose -p irads-portfolio --env-file .env -f compose.portfolio.yml up -d --wait --wait-timeout 240

Inspect service health:

    docker compose -p irads-portfolio --env-file .env -f compose.portfolio.yml ps

The configuration provides:

- PostgreSQL/PostGIS
- Redis
- Apache Kafka
- ZooKeeper

Database initialization scripts run when a fresh
PostgreSQL data volume is initialized.

Existing volumes are not automatically reinitialized.

## 5. Kafka Topic Initialization

Create the raw event topic:

    docker compose -p irads-portfolio --env-file .env -f compose.portfolio.yml exec -T kafka kafka-topics --bootstrap-server localhost:29092 --create --if-not-exists --topic raw_anomaly_events --partitions 3 --replication-factor 1

Create the dead-letter topic:

    docker compose -p irads-portfolio --env-file .env -f compose.portfolio.yml exec -T kafka kafka-topics --bootstrap-server localhost:29092 --create --if-not-exists --topic raw_anomaly_events_dlq --partitions 3 --replication-factor 1 --config retention.ms=604800000 --config cleanup.policy=delete --config min.insync.replicas=1

List available topics:

    docker compose -p irads-portfolio --env-file .env -f compose.portfolio.yml exec -T kafka kafka-topics --bootstrap-server localhost:29092 --list

The configured DLQ retention is seven days.
This is not a guarantee of exact deletion timing.

## 6. Start FastAPI

Open a dedicated PowerShell terminal in irads-backend.

Load the local environment before importing the application:

    .\.venv\Scripts\python.exe -c "from dotenv import load_dotenv; load_dotenv('.env', override=True); import uvicorn; uvicorn.run('backend.main:app', host='127.0.0.1', port=18000)"

Local API documentation:

    http://127.0.0.1:18000/docs

Health endpoint:

    http://127.0.0.1:18000/health

The API is bound to loopback for isolated local testing.

## 7. Start Kafka Consumer

Open a separate PowerShell terminal in irads-backend.

Start the consumer with the local environment loaded:

    .\.venv\Scripts\python.exe -c "from dotenv import load_dotenv; load_dotenv('.env', override=True); import runpy; runpy.run_module('consumer.anomaly_consumer', run_name='__main__')"

Keep the API and consumer terminals running.

## 8. Verify Infrastructure

From a third PowerShell terminal:

    Invoke-RestMethod -Uri "http://127.0.0.1:18000/health"

Expected dependency status:

    postgres: ok
    kafka: ok
    redis: ok

Inspect consumer group status:

    docker compose -p irads-portfolio --env-file .env -f compose.portfolio.yml exec -T kafka kafka-consumer-groups --bootstrap-server localhost:29092 --describe --group irads-portfolio-consumer

Consumer lag depends on current event processing.

## 9. Backend Regression Tests

From irads-backend:

    .\.venv\Scripts\python.exe -m pytest test_api_validation.py test_jwt_security.py test_kafka_resilience.py -q

Previously verified results:

- API model validation: 28 tests.
- JWT security: 12 tests.
- Kafka resilience: 28 tests.
- Combined backend suite: 68 passing tests.

The JWT test configuration requires the isolated local
environment file.

A dependency-level OpenTelemetry deprecation warning
may appear without causing test failure.

## 10. Machine Learning Environment

Create a separate virtual environment:

    py -3.10 -m venv .venv-ml

Install the tested ML dependency snapshot:

    .\.venv-ml\Scripts\python.exe -m pip install -r requirements-ml.txt

Check dependencies:

    .\.venv-ml\Scripts\python.exe -m pip check

Run model and preprocessing contract tests:

    .\.venv-ml\Scripts\python.exe -m unittest ml.testing.test_model_contract ml.testing.test_preprocessing_contract -v

Previously verified result: six passing tests.

These tests establish model and preprocessing contracts,
not real-world classification accuracy.

## 11. Nested Mobile Application

From the repository root:

    cd irads-mobile

Install locked dependencies:

    npm ci

Run TypeScript validation:

    npx tsc --noEmit

Run mobile speed-gate regression tests:

    node --test tests/speedGate.test.cjs

Previously verified result: 12 passing tests.

Check Expo dependency compatibility:

    npx expo install --check

The nested application uses EXPO_PUBLIC_IRADS_API_URL
for its backend URL.

Google Maps configuration uses GOOGLE_MAPS_API_KEY.

A physical phone cannot reach the development computer
through the phone's own 127.0.0.1 address.

Physical-device integration requires a separately configured
reachable backend and appropriate transport security.

Native TensorFlow Lite inference requires a compatible
native development or production build.

Expo Go is not sufficient for native TFLite inference.

Native Android runtime integration was not independently
reverified during the portfolio hardening phase.

## 12. Original Root Mobile Application

The repository also contains the original root mobile app.

Its development instructions remain in README.md.

Root and nested mobile applications have different
package scripts and should not be treated as interchangeable.

## 13. Stop Local Services

Stop the dedicated API and consumer processes using Ctrl+C.

Stop the isolated infrastructure from irads-backend:

    docker compose -p irads-portfolio --env-file .env -f compose.portfolio.yml stop

This preserves existing data volumes.

Do not use docker compose down -v unless intentional
permanent removal of local development data is required.

## 14. Security and Operational Limitations

- The local infrastructure is not production hardened.
- Kafka uses plaintext transport and one broker.
- Dead-letter payloads may contain sensitive telemetry.
- Base64 encoding does not provide encryption.
- Raw telemetry retrieval is disabled by default.
- Enabling raw retrieval does not add administrative access control.
- Exactly-once event processing is not guaranteed.
- Real-world model accuracy and production load capacity
  remain unmeasured.
- Three moderate npm audit findings remained at the
  last dependency audit.
- Dependency snapshots represent tested Windows environments.

## 15. Project Attribution

IRADS is a local portfolio extension of the collaborative
SPARDHA academic project.

See README.PORTFOLIO.md for project origins, individual
contributions, verification evidence and publication terms.

Public redistribution requires appropriate authorization.
