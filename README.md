# IRADS - Intelligent Road Anomaly Detection System

A mobile-first road hazard detection and event-processing
platform combining on-device machine learning, asynchronous
backend processing and geospatial intelligence.

IRADS is a locally maintained portfolio extension of the
collaborative SPARDHA academic project.

## Project Overview

IRADS combines smartphone motion sensors, GPS metadata,
TensorFlow Lite inference and an event-driven backend
to detect, process and retrieve road anomaly reports.

## Key Features

- Accelerometer and gyroscope based anomaly detection.
- On-device TensorFlow Lite inference.
- SQLite-based local persistence and synchronization.
- Device registration and JWT authentication.
- Strict anomaly payload validation.
- Atomic Redis rate limiting.
- Asynchronous Apache Kafka event processing.
- Dead-letter handling for malformed events.
- Conflict-safe raw anomaly insertion.
- PostGIS proximity and route corridor queries.
- Raw telemetry privacy controls.
- Isolated Docker Compose infrastructure.
- Automated backend and mobile regression tests.

## System Architecture

    Smartphone Sensors + GPS
              |
    Sensor Window Processing
              |
    TensorFlow Lite Inference
              |
    SQLite Persistence and Sync
              |
    FastAPI + JWT Authentication
              |
    Pydantic Validation + Redis
              |
    Kafka Raw Event Topic
              |
    Kafka Consumer Validation
          /           \
      Valid          Invalid
        |               |
    PostgreSQL      Dead-Letter
    + PostGIS          Topic
        |
    Anomaly Confirmation
        |
    Nearby and Along-Route APIs
        |
    Mobile Map and Hazard Alerts

The architecture represents the implemented system design.
Native Android runtime integration was not independently
reverified during the portfolio hardening phase.

## Technology Stack

| Layer | Technologies |
| --- | --- |
| Mobile | React Native, Expo, TypeScript |
| Machine Learning | TensorFlow, Keras, TensorFlow Lite |
| Data Processing | NumPy, Pandas, Scikit-learn |
| Backend | Python, FastAPI, Pydantic |
| Event Streaming | Apache Kafka, aiokafka |
| Database | PostgreSQL, PostGIS, asyncpg |
| Rate Limiting | Redis, Lua |
| Authentication | JWT, python-jose |
| Local Persistence | SQLite |
| Infrastructure | Docker Compose |
| Testing | Pytest, HTTPX, Node.js |

## Machine Learning

The bundled TensorFlow Lite model uses the following contract:

| Property | Value |
| --- | --- |
| Input shape | 1 x 20 x 8 |
| Input type | float32 |
| Output shape | 1 x 3 |
| Classes | NORMAL, POTHOLE, SPEED_BREAKER |
| Model size | Approximately 222 KiB |

Input features:

- acc_x, acc_y, acc_z
- gyro_x, gyro_y, gyro_z
- acc_mag, gyro_mag

Normalization parameters accompany the model artifacts.

Model contract tests and a synthetic Keras-to-TFLite
comparison passed. These checks establish model compatibility
and numerical consistency for tested inputs, not field accuracy.

## Backend API

| Method | Endpoint | Purpose |
| --- | --- | --- |
| GET | /health | Infrastructure health |
| POST | /api/v1/dev/register | Device registration |
| POST | /api/v1/dev/token | Token issuance |
| POST | /api/v1/anomalies | Authenticated ingestion |
| GET | /api/v1/anomalies/nearby | Nearby confirmed anomalies |
| GET | /api/v1/anomalies/raw/nearby | Raw telemetry, disabled by default |
| POST | /api/v1/anomalies/along-route | Route corridor queries |

FastAPI interactive documentation is available at /docs.

## Portfolio Engineering Improvements

### Input Validation

Strict validation covers UUIDs, coordinate bounds,
confidence values, numeric types, timestamps and
hexadecimal device identifiers.

### Atomic Rate Limiting

A Redis Lua script performs counter increment and
expiration management atomically.

The configured limit is 50 requests per device within
a 3600-second counter window.

Excess requests receive HTTP 429 and Retry-After.

### Kafka Consumer Resilience

Incoming events are validated before database processing.

Malformed events are published to a dead-letter topic
before their source offsets are committed.

Valid events are persisted and processed before manual
offset commitment.

Conflict-safe insertion prevents duplicate raw records
for the same event identifier.

Exactly-once processing is not claimed.

### Privacy Protection

Raw telemetry retrieval is disabled by default.

Confirmed anomaly retrieval remains available for
nearby and route-aware queries.

### Reproducible Infrastructure

Separate Docker Compose infrastructure isolates local
Kafka, ZooKeeper, PostgreSQL/PostGIS and Redis services.

Host-facing infrastructure ports are bound to loopback.

Backend and ML dependency snapshots are maintained
in separate files.

## Testing and Verification

| Verification | Observed Result |
| --- | --- |
| API model regression | 28 passing tests |
| JWT security regression | 12 passing tests |
| Kafka resilience regression | 28 passing tests |
| Combined backend regression | 68 passing tests |
| Mobile speed-gate regression | 12 passing tests |
| ML contract and preprocessing | 6 passing tests |
| Invalid authenticated HTTP payloads | 17 rejected cases |
| Redis concurrency | 50 accepted, 50 rejected |
| Kafka malformed-event integration | 4 events routed to DLQ |
| Kafka valid-event integration | Event persisted |
| Kafka consumer lag | Zero at final observed check |
| Raw telemetry privacy | HTTP 404 |
| Confirmed nearby API | HTTP 200 |
| Rate limiting | HTTP 429 |
| Infrastructure health | All three dependencies healthy |

These results represent separate local test suites and
integration checks, not unified code coverage or a
production performance benchmark.

## Repository Organization

- irads-backend/backend: FastAPI application.
- irads-backend/consumer: Kafka event processing.
- irads-backend/db: Database initialization and migrations.
- irads-backend/ml: ML pipeline and model artifacts.
- irads-backend/compose.portfolio.yml: Isolated infrastructure.
- irads-backend/requirements-portfolio.txt: Backend dependencies.
- irads-backend/requirements-ml.txt: ML dependencies.
- irads-mobile: Nested mobile application.
- Root mobile source: Existing collaborative application.
- README.md: Original mobile development documentation.
- REPORT.md: Existing codebase report.

## Local Development

Tested environment:

- Windows
- Python 3.10.11
- Node.js 24.19.0
- npm 11.17.0
- Docker Compose

| Service | Local Port |
| --- | --- |
| FastAPI | 18000 |
| PostgreSQL/PostGIS | 15433 |
| Kafka | 19092 |
| Redis | 16379 |

Never commit populated environment files, credentials,
private sensor recordings or sensitive telemetry.

## Known Limitations

- Native Android runtime requires additional verification.
- Real-world ML classification accuracy remains unmeasured.
- Production throughput and latency remain unmeasured.
- Local Kafka uses a single broker and plaintext transport.
- Dead-letter payloads are Base64-encoded, not encrypted.
- DLQ publication and offset commitment are not atomic.
- Confirmed anomalies may originate from one high-confidence report.
- Three moderate npm audit findings remain.
- Fresh-installation and cross-platform reproducibility
  require additional verification.

## Project Origins and Contributions

The original SPARDHA system was developed collaboratively
as an academic engineering project.

Original project contributors include T Dhanush,
Yagnesh L and Vikas Reddy.

Yagnesh L's recorded original Git contributions include
ML training, preprocessing, normalization artifacts and
TensorFlow Lite model integration.

The subsequent local portfolio extension includes
AI-assisted API validation, privacy controls, atomic
Redis rate limiting, Kafka resilience, dependency
maintenance, isolated infrastructure and regression tests.

The original collaborative Git history is preserved.

## Publication and Licensing

This portfolio extension does not establish sole
authorship of the original collaborative system.

Public redistribution requires appropriate authorization
from the relevant rights holders.

Existing component-specific license notices remain intact.
No new project-wide license is asserted.


## Additional Documentation

- [Local Setup and Testing Guide](LOCAL_SETUP.md)
- [Original SPARDHA Documentation](README.SPARDHA.md)
- [Original Project Report](REPORT.md)


## Publication Provenance

This repository is an attributed publication snapshot
of the collaborative SPARDHA project and subsequent
portfolio engineering improvements.

See [Publication Provenance](PROVENANCE.md) for
original contributors, source history and publication details.
