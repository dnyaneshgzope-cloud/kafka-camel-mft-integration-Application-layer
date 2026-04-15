# kafka-camel-app-layer

For the full two-service runbook, Docker deployment, Postman assets, and verification workflow, see ../kafka-camel-middleware-layer/PROJECT_DOCUMENTATION.md.

## Overview

The **Application Layer** of the Kafka-Camel pipeline. This service exposes the HTTP REST API, handles Kafka message production, and manages the database access layer.

### Responsibilities
| Area | Details |
|---|---|
| **REST API** | Send messages, query DB, manage DLQ, MFT file upload |
| **Kafka Producer** | Camel route `direct:sendMessage → Kafka topic` |
| **Database** | JPA entities + repositories (MessageEvent, DLQMessage) |
| **GCP Storage** | Stores inbound files in GCS (or local disk in dev) |
| **GCP Secrets** | Reads credentials from Secret Manager |

### Sister Repository
The **Middleware Layer** (`kafka-camel-middleware-layer`) handles:
- MFT file ingestion (watches folder → Kafka)
- Kafka consumer → archive to GCS + DB
- ServiceNow incident creation on DLQ failures
- GitLab pipeline triggers

Both services communicate **exclusively via Kafka topics**.

---

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/send` | Send a message to Kafka |
| `GET` | `/api/messages` | Get all in-memory messages |
| `GET` | `/api/dlq/messages` | Get DLQ messages |
| `POST` | `/api/mft/upload` | Upload a file (multipart) |
| `POST` | `/api/mft/upload/text` | Upload text content (JSON) |
| `GET` | `/api/mft/status/{id}` | Check upload status |
| `GET` | `/api/db/messages` | Query DB message records |
| `GET` | `/api/db/messages/stats` | DB message statistics |
| `GET` | `/api/kafka/topics` | List Kafka topics |
| `GET` | `/api/kafka/consumer/status` | Consumer route status |
| `POST` | `/api/kafka/consumer/pause` | Pause Kafka consumer |
| `POST` | `/api/kafka/consumer/resume` | Resume Kafka consumer |
| `GET` | `/api/kafka/consumer/lag` | Consumer lag |

---

## Configuration

Copy `.env.example` and fill in values:

```bash
KAFKA_BROKERS=localhost:9092
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5432/message_store
SPRING_DATASOURCE_USERNAME=msguser
SPRING_DATASOURCE_PASSWORD=msgpass123
GCP_PROJECT_ID=your-gcp-project
GCP_STORAGE_BUCKET=your-bucket
APP_RUNTIME_MODE=local   # or gcp
DYNATRACE_URI=https://{your-env-id}.live.dynatrace.com/api/v2/metrics/ingest
DYNATRACE_API_TOKEN=dt0c01.xxx...
```

---

## Build & Run

```bash
# Maven build
mvn clean package -DskipTests

# Run locally
java -jar target/kafka-camel-app-layer-1.0.0.jar

# Docker (full build)
docker build -t kafka-camel-app-layer:latest .

# Docker (fast local dev — pre-built JAR)
docker build -f Dockerfile.local -t kafka-camel-app-layer:local .
```

---

## Architecture Diagram

```
┌─────────────────────────────────┐      Kafka Topics      ┌──────────────────────────────────────┐
│      kafka-camel-app-layer      │ ─────────────────────► │   kafka-camel-middleware-layer        │
│                                 │                         │                                      │
│  REST API (port 8080)           │ ◄───────────────────── │  File MFT Ingest                     │
│  Kafka Producer Route           │   messages-topic        │  Kafka Consumer Route                │
│  Database (PostgreSQL)          │   orders-topic          │  ServiceNow DLQ Handler              │
│  GCS Storage                    │   invoices-topic        │  GitLab Pipeline Trigger             │
└─────────────────────────────────┘                         └──────────────────────────────────────┘
```

