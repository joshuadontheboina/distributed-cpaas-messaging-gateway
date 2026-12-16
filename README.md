# Distributed CPaaS Messaging Gateway

An online store can confirm an order without waiting for an SMS provider. It submits a notification to this gateway, receives a tracking ID, and can check the result later. A Python worker processes the request in the background.

This local Communications Platform as a Service (CPaaS) project supports SMS and email requests through a **mock provider**. The database, queues, retries, and event history run locally. No SMS or email leaves the system.

## Run the double-tick SMS demo

Start Docker Desktop or Docker Engine with Compose. Install Git and Python 3 on the host. Docker builds the Go gateway and Python worker.

```bash
git clone https://github.com/joshuadontheboina/distributed-cpaas-messaging-gateway.git
cd distributed-cpaas-messaging-gateway
docker compose up -d --build
docker compose ps
```

If you already have the latest code, start with the Docker commands in the project root. The delivery changes are included in the repository. Fresh clones can skip the script's setup mode.

Check that the [gateway](http://localhost:8080/health) and [worker](http://localhost:8000/health) respond, then run the demo from the same directory.

```bash
python3 delivery_demo.py demo
```

The script submits an SMS and prints its ID. At the first tick, press **Enter** to simulate a delivery receipt.

```text
Message ID 3048abed-a3db-4777-90eb-a9fca3f728a8
✓ sent     The simulator accepted the SMS.
Press Enter to simulate the phone receiving it.
Mock receipt recorded.
✓✓ delivered     Simulated receipt confirmed through the API.
```

The script then prints the event history. Each run creates a new ID. These four events came from the example above.

| Time (UTC) | Status | What happened |
| --- | --- | --- |
| 07:29:48.803 | `queued` | The gateway saved the request. |
| 07:29:49.054 | `processing` | The worker started its first attempt. |
| 07:29:49.208 | ✓ `sent` | The mock provider accepted the SMS. |
| 07:30:29.916 | ✓✓ `delivered` | The operator pressed Enter and the script recorded a simulated receipt. |

The gap between the ticks includes the time spent waiting for keyboard input. **Neither tick proves that a real phone received or displayed a message.**

## How a notification moves through the system

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Go gateway
    participant D as PostgreSQL
    participant Q as RabbitMQ
    participant W as Python worker
    C->>G: POST /v1/messages
    G->>D: Save message and outbox entry together
    G-->>C: 202 Accepted with tracking ID
    G->>D: Publisher reads pending outbox entries
    G->>Q: Publish job with message ID
    Q->>W: Dispatch job
    W->>D: Load message and record processing
    W->>W: Call mock provider
    W->>D: Record sent or schedule a retry
    C->>G: GET status or event history
    G-->>C: Return current status or timeline
```

- **Go API** validates requests and returns a tracking ID. A transactional outbox saves the message and the work to publish in one database transaction. The publisher can pick up pending work separately.
- **Redis** counts submissions per IP in 60-second windows. The gateway caches final states for 30 seconds. It leaves `sent` uncached so the next status lookup can show a new receipt immediately.
- **RabbitMQ** holds jobs for the worker. Failed attempts can pass through a retry queue. Jobs that exhaust the attempt limit go to a dead-letter queue for inspection.
- **Python and FastAPI** run the queue consumer and expose worker health. The worker retrieves the recipient and text from PostgreSQL using the message ID.
- **PostgreSQL** keeps the current status in `messages` and the timestamped history in `delivery_events`. The demo runs a command inside the worker container to update both in one transaction. It then reads the result through the Go API.

## Try the HTTP API

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/health` | Check the gateway process |
| POST | `/v1/messages` | Submit an SMS or email |
| GET | `/v1/messages/{id}` | Retrieve the message and current status |
| GET | `/v1/messages/{id}/events` | Retrieve the recorded events |

### Submit a notification

```bash
curl -i http://localhost:8080/v1/messages \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-1001-shipped' \
  -d '{"channel":"sms","recipient":"+12025550142","body":"Your order has shipped."}'
```

The first request returns `202 Accepted` with `id`, `status`, `created`, and `status_url`. A client can retry the same request with the same key and receive the existing message with `200 OK`. Changing the payload while reusing the key returns `409 Conflict`. Use a fresh key for each new notification.

Both channels require a recipient and body. Email also requires a subject. Invalid input returns `400`, exceeding the IP limit returns `429`, and an unavailable rate limiter returns `503`.

### Inspect a message and simulate a receipt

Replace the example ID with the ID returned by your POST. Run the receipt command after the status reaches `sent`.

```bash
ID='3048abed-a3db-4777-90eb-a9fca3f728a8'
curl -sS "http://localhost:8080/v1/messages/$ID"
python3 delivery_demo.py receipt "$ID"
curl -sS "http://localhost:8080/v1/messages/$ID/events"
```

The receipt command accepts a mock SMS in the `sent` state. Replaying it after delivery leaves the history unchanged. Email requests do not support this manual receipt.

### Observe retries and dead-letter handling

The mock provider rejects recipients containing `fail`. Use a separate key for this example.

```bash
curl -i http://localhost:8080/v1/messages \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: retry-demo-001' \
  -d '{"channel":"email","recipient":"fail@example.com","subject":"Retry test","body":"Simulate a provider failure."}'
```

Use the returned ID to query the events endpoint. Look for `processing` and `retry_scheduled` events, followed by `dead_letter` after the configured limit. The default is three attempts total, including the first one. Inspect the queues in the [RabbitMQ dashboard](http://localhost:15672/).

## Troubleshooting

If the demo prints `No sent status yet`, keep the message ID and inspect the services.

```bash
docker compose ps -a
docker compose logs --tail=50 worker rabbitmq
```

If the worker exited with `AMQPConnectionError: [Errno 111] Connection refused` during startup, wait for RabbitMQ to become healthy, then restart the worker.

```bash
docker compose restart worker
docker compose logs --tail=10 worker
```

Look for `Worker consuming messages`. Check the original ID before submitting another request. If the worker has since recorded `sent`, use the receipt command above to finish that same demo.

Stop the local services with `docker compose down`.

## Source guide

| Path | Responsibility |
| --- | --- |
| [cmd/gateway](cmd/gateway/) | Gateway startup |
| [internal/httpapi](internal/httpapi/) | HTTP routes, validation, rate limiting and status cache |
| [internal/store](internal/store/) and [db/init.sql](db/init.sql) | Database operations and schema |
| [internal/broker](internal/broker/) | RabbitMQ integration |
| [worker/app.py](worker/app.py) | Consumer, mock provider, retries and delivery events |
| [delivery_demo.py](delivery_demo.py) | Interactive SMS demo and manual receipt |
| [docker-compose.yml](docker-compose.yml) | Local service configuration |
| [tests](tests/) | Smoke tests |

## Scope and next steps

This project demonstrates asynchronous processing and delivery tracking on a local machine. A production integration would need a real provider, authenticated delivery webhooks, client authentication, tenant isolation, and monitoring. Request idempotency prevents duplicate submissions for a given key. It does not guarantee exactly-once delivery to an external provider.
