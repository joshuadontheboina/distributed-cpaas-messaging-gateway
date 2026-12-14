# Distributed CPaaS Messaging Gateway

A distributed, asynchronous messaging gateway built with **Go, Python, FastAPI, PostgreSQL, Redis, RabbitMQ, and Docker**.

The system provides a centralized API for submitting SMS and email notification requests, processing them asynchronously, tracking delivery status, and handling transient failures through retries and dead-letter queues.

The project uses a deterministic mock notification provider, allowing the complete message lifecycle to be tested locally without external SMS or email credentials.

## Architecture

```mermaid
flowchart TD
    A[Client Application] --> B[Go API Gateway]
    B --> C[Redis]
    B --> D[(PostgreSQL)]
    D --> E[Transactional Outbox Publisher]
    E --> F[RabbitMQ]
    F --> G[Python FastAPI Worker]
    G --> H[Mock Notification Provider]
    G --> D
    F --> I[Retry Queue]
    I --> F
    F --> J[Dead Letter Queue]
```

### Core Components

- **Go API Gateway:** Exposes REST endpoints, validates incoming requests, enforces idempotency, and applies IP-based rate limiting.
- **Transactional Outbox:** Stores outgoing message events in PostgreSQL and publishes them to RabbitMQ, reducing the risk of database and message-broker inconsistencies.
- **RabbitMQ:** Decouples API requests from asynchronous message processing.
- **Python Worker:** Consumes queued messages, invokes the provider adapter, updates message states, and records delivery events.
- **PostgreSQL:** Stores message records, processing states, delivery history, and outbox records.
- **Redis:** Implements fixed-window request rate limiting and caches message-status responses with a 30-second TTL.
- **Docker Compose:** Runs the gateway, worker, database, cache, and message broker as separate services.

## Technology Stack

| Technology | Purpose |
|---|---|
| Go | API gateway and request handling |
| Python / FastAPI | Asynchronous worker service |
| PostgreSQL | Persistent storage |
| Redis | Rate limiting and caching |
| RabbitMQ | Message queuing and retries |
| Docker | Containerization |
| Docker Compose | Local service orchestration |

## Getting Started

### Prerequisites

- Docker Desktop
- Git

### Run the application

Clone the repository:

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd cpaas-messaging-gateway
```

Start all services:

```bash
docker compose up --build
```

### Service Endpoints

| Service | URL |
|---|---|
| Go Gateway Health | http://localhost:8080/health |
| Worker Health | http://localhost:8000/health |
| RabbitMQ Management | http://localhost:15672 |

RabbitMQ dashboard credentials for local development:

- Username: `guest`
- Password: `guest`

## API Usage

### 1. Submit a notification

```bash
curl -i -X POST http://localhost:8080/v1/messages \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-1001-confirmation" \
  -d '{
    "channel": "sms",
    "recipient": "+919876543210",
    "body": "Your order has shipped"
  }'
```

Expected response: HTTP `202 Accepted`, with a message ID and status URL.

### 2. Retrieve message status

Replace `<MESSAGE_ID>` with the ID returned by the submission endpoint.

```bash
curl http://localhost:8080/v1/messages/<MESSAGE_ID>
```

### 3. Retrieve delivery history

```bash
curl http://localhost:8080/v1/messages/<MESSAGE_ID>/events
```

### 4. Test retry and dead-letter handling

Use a recipient containing `fail` to trigger the mock provider's simulated failure:

```json
{
  "channel": "sms",
  "recipient": "fail@example.com",
  "body": "Test retry handling"
}
```

The worker retries failed messages up to the configured maximum attempts. Messages that exhaust their retries are routed to the dead-letter queue.

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | Gateway health check |
| POST | `/v1/messages` | Submit a notification |
| GET | `/v1/messages/{id}` | Retrieve message status |
| GET | `/v1/messages/{id}/events` | Retrieve delivery history |

### Idempotency

Message submission requires an `Idempotency-Key` header.

- First submission: HTTP `202`.
- Repeated submission with the same key: returns the original message rather than creating a duplicate.

### Message Lifecycle

Successful delivery:

`queued → processing → sent`

Retry flow:

`queued → processing → retrying → processing → sent`

Failed delivery:

`queued → processing → retrying → dead_letter`

## Reliability and Performance Features

- Asynchronous processing using RabbitMQ.
- Transactional outbox pattern for reliable message publishing.
- Idempotency to prevent duplicate message creation.
- Configurable retry attempts.
- Dead-letter queue for messages that exhaust retries.
- Redis-based fixed-window rate limiting.
- Redis message-status caching with a 30-second TTL.
- PostgreSQL-backed message and delivery-event persistence.

**Caching note:** Message-status responses are cached for 30 seconds. Because workers update message states asynchronously, a cached status may temporarily lag behind the database.

## Project Structure

```text
cpaas-messaging-gateway/
├── cmd/
│   └── gateway/
│       └── main.go
├── db/
│   └── init.sql
├── docs/
│   └── INTERVIEW_PREP.md
├── internal/
│   ├── broker/
│   ├── config/
│   ├── httpapi/
│   └── store/
├── tests/
│   └── smoke.sh
├── worker/
│   ├── app.py
│   └── requirements.txt
├── Dockerfile.gateway
├── Dockerfile.worker
├── docker-compose.yml
├── go.mod
├── go.sum
└── README.md
```

## Limitations and Future Improvements

This is a local portfolio implementation, not a production-hardened commercial CPaaS platform.

Potential production enhancements include:

- Authentication and tenant isolation.
- Real SMS and email provider integrations.
- Webhook delivery and signature verification.
- Provider-specific delivery tracking.
- Structured logging, metrics, and distributed tracing.
- Database migrations and stronger validation.
- Secure secret management and TLS.
- Cache invalidation when message states change.
- Integration and load testing.

## Author

Developed as a distributed systems and backend engineering portfolio project.