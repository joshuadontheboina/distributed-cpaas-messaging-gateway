# Interview preparation — Distributed CPaaS Messaging Gateway

## 1. 60-second project explanation

“I built a distributed notification gateway that accepts SMS and email requests over REST and processes delivery asynchronously. A Go API validates each request, applies Redis-based rate limiting and idempotency, then writes the message and an outbox event in a single PostgreSQL transaction. An outbox publisher transfers committed jobs to RabbitMQ. Python workers consume those jobs, call a provider adapter, and persist delivery state and event history. Transient errors are retried through a delayed queue, while exhausted jobs are moved to a dead-letter queue. Docker Compose runs the complete local system. The design separates request acceptance from slow provider calls, so API latency is not tied to delivery latency.”

Do not claim real SMS/email delivery: the included adapter is a mock provider. Explain that a real provider can implement the same adapter contract.

## 2. Component-by-component explanation

### Go API gateway
- Owns the synchronous client contract: parse, validate, rate-limit, deduplicate, persist, acknowledge.
- Returns HTTP 202 because acceptance is asynchronous; it does not mean the message has been delivered.
- Uses bounded request bodies and strict JSON decoding to reject malformed/unknown fields.
- Exposes `GET /v1/messages/{id}` and `/events` for status and audit history.

### PostgreSQL
- `messages` is the current-state record; `delivery_events` is the append-only lifecycle history; `outbox` is the durable handoff to the broker.
- The message insert and outbox insert share one DB transaction. This is the transactional outbox pattern.
- A unique idempotency key prevents duplicate message creation.
- Indexes support status/time queries and event lookup.

### Transactional outbox
A direct “insert DB row, then publish RabbitMQ message” has a dual-write gap. If the DB commit succeeds and RabbitMQ is unavailable, the message exists but is never queued. The outbox row commits with the message. A background publisher retries publishing unpublished rows.

The publisher can crash after publishing but before marking the row published. Therefore the outbox is at-least-once, not exactly-once. Consumers and provider calls must be idempotent. For multiple publisher replicas, claim rows with `SELECT ... FOR UPDATE SKIP LOCKED` and use publisher confirms.

### RabbitMQ
- Durable exchange/queues plus persistent messages reduce loss on broker restart.
- `messages.main` holds ready work.
- `messages.retry` uses a TTL and dead-letter exchange to return a message to the main queue after a delay.
- `messages.dead` stores exhausted jobs for investigation/replay.
- `prefetch_count=10` limits unacknowledged work per worker and provides backpressure.

### Python worker
- Owns slow provider I/O and delivery state transitions.
- A successful provider response changes state to `sent` and records a provider ID.
- A transient error changes state to `retrying`; after the configured attempt limit it becomes `dead_letter`.
- A production implementation should classify provider errors into transient (timeouts, 429, selected 5xx) and permanent (invalid recipient, blocked destination, malformed request), rather than retry every exception.

### Redis
- Implements an IP-based fixed-window request limiter with `INCR` and a one-minute expiry.
- Redis is not the source of truth for message state; PostgreSQL is.
- Production improvements: atomic Lua script to set expiry safely, tenant/API-key-based quotas, sliding-window/token-bucket algorithm, and fail-open/fail-closed policy.

## 3. API behavior to memorize

| Scenario | Expected behavior |
|---|---|
| Valid new request | 202 Accepted; create message + outbox |
| Same key and same payload | 200; return original message; no duplicate job |
| Same key, different payload | 409 Conflict |
| Missing idempotency key | 400 Bad Request |
| Invalid channel/body | 400 Bad Request |
| Rate limit exceeded | 429 Too Many Requests |
| Invalid message UUID | 400 Bad Request |
| Unknown message UUID | 404 Not Found |
| Dependency unavailable | 503/500 depending on operation |

## 4. Important concepts and interview questions

### Architecture and distributed systems

**Q1. What is CPaaS?**  
Communications Platform as a Service exposes communication capabilities such as SMS, voice, email and messaging through APIs, allowing applications to integrate communications without operating telecom infrastructure themselves.

**Q2. Why is this system distributed?**  
The API, broker, worker, database and cache are separate processes/services with independent responsibilities and failure modes. They communicate over network protocols and can be scaled independently.

**Q3. Why asynchronous processing?**  
Provider calls can be slow or unreliable. The API should acknowledge durable acceptance quickly instead of holding an HTTP connection open while delivery occurs. A queue absorbs bursts and workers process at a controlled rate.

**Q4. Why RabbitMQ instead of processing inside the API?**  
RabbitMQ buffers work, decouples producer and consumer lifecycles, supports acknowledgements, routing, retries and competing consumers. Synchronous processing couples API availability and latency to provider availability.

**Q5. What does HTTP 202 mean?**  
The request has been accepted for processing, not completed. The client must query status or receive a webhook for the eventual result.

**Q6. What is backpressure?**  
A mechanism that prevents producers from overwhelming consumers or downstream providers. Queue depth, consumer prefetch, worker concurrency and provider rate limits are common controls.

**Q7. What happens if the worker is slower than incoming traffic?**  
Queue depth grows. Monitor ready/unacknowledged messages and oldest-message age, scale workers within provider limits, apply tenant quotas, and reject/throttle requests before storage or queue capacity is exhausted.

**Q8. What is horizontal scaling?**  
Run multiple stateless gateway instances behind a load balancer and multiple competing worker instances consuming the same queue. Shared state remains in PostgreSQL/Redis/RabbitMQ.

**Q9. What is eventual consistency here?**  
After a 202 response, the message may remain `queued` until a worker updates it. The status endpoint can temporarily show an earlier state because delivery is asynchronous.

**Q10. Can this guarantee exactly-once delivery?**  
Not end-to-end in a general distributed system. A crash can happen after a provider accepts a message but before the worker stores success. The practical design is at-least-once processing plus idempotency keys and provider-side deduplication where supported.

### RabbitMQ and queues

**Q11. What is a message broker?**  
Middleware that accepts messages from producers and routes/buffers them for consumers, decoupling service timing and availability.

**Q12. Exchange vs queue?**  
An exchange routes published messages using routing rules; a queue stores messages until consumers receive them. A binding connects a queue to an exchange with a routing key/pattern.

**Q13. What is an acknowledgement?**  
A consumer ack tells RabbitMQ processing completed, allowing the broker to remove the message. Without ack, a message can be redelivered after consumer/channel failure.

**Q14. What is prefetch?**  
The maximum number of unacknowledged messages delivered to a consumer. It limits in-flight work and prevents a slow worker from accumulating unlimited deliveries.

**Q15. What is a dead-letter queue?**  
A queue for messages that cannot or should not be processed normally, such as rejected messages, expired messages or messages exceeding retry policy. It supports debugging and controlled replay.

**Q16. How does delayed retry work here?**  
The worker publishes a failed job to a retry queue configured with a message TTL and dead-letter routing back to the main exchange. Once TTL expires, RabbitMQ routes it back for another attempt.

**Q17. What is the poison-message problem?**  
A message that always fails can loop forever and consume resources. Limit attempts, classify permanent failures, use a DLQ and alert on repeated failures.

**Q18. Durable queue vs persistent message?**  
Durable queues survive broker restart. Persistent messages request disk persistence. Both matter; publisher confirms are also needed to know the broker accepted the publication.

**Q19. What is competing-consumer pattern?**  
Multiple workers consume from one queue. RabbitMQ distributes messages among them, increasing throughput while each message is handled by one consumer at a time under normal delivery semantics.

### PostgreSQL and data modeling

**Q20. Why PostgreSQL?**  
Message state and audit history need durable storage, transactions, constraints, indexes and reliable querying. PostgreSQL provides ACID transactions and relational integrity.

**Q21. Why separate messages and delivery_events?**  
`messages` stores the latest snapshot for fast status reads. `delivery_events` stores the chronological history for audit/debugging. This avoids overwriting lifecycle evidence.

**Q22. What is a transaction?**  
A group of database operations that commit atomically or roll back together. The message and outbox insert must both happen or neither should happen.

**Q23. What is an index?**  
An auxiliary data structure that speeds up reads/filtering/order operations at the cost of storage and write overhead. Index columns should match real query patterns.

**Q24. What is `ON CONFLICT` used for?**  
PostgreSQL upsert/conflict handling. Here a unique idempotency key lets the API detect an existing submission without creating a second message.

**Q25. Why not store every status update only in the message row?**  
A single row only preserves current state. An event table preserves the sequence, timestamps and error details needed for support and audit.

**Q26. How would you handle data growth?**  
Partition large event tables by time, archive old events, define retention policies, index carefully, and use read replicas if read load justifies them.

### Redis, API design and reliability

**Q27. How does the rate limiter work?**  
Redis `INCR` atomically increments a counter for an IP-based key; the first request sets a one-minute TTL. Requests above the configured limit receive HTTP 429. This is a fixed-window limiter.

**Q28. What are limitations of fixed-window rate limiting?**  
A client can burst at the boundary of adjacent windows. Token bucket or sliding-window algorithms smooth bursts. The current example also uses IP rather than authenticated tenant identity.

**Q29. What is idempotency?**  
Repeating the same logical request has the same effect as executing it once. A unique client-supplied key maps retries to the original message instead of creating duplicate notifications.

**Q30. Why should a reused key with a different payload return 409?**  
Otherwise a client bug could silently map a different operation to an earlier request. The API should bind a key to one payload/fingerprint and reject conflicting reuse.

**Q31. What is a retry policy?**  
A rule defining which failures can be retried, how many attempts are allowed, and the delay between attempts. Production systems commonly use exponential backoff with jitter and a maximum delay.

**Q32. Why use exponential backoff and jitter?**  
Backoff reduces pressure on a failing dependency. Jitter randomizes retry times so many clients do not retry simultaneously (the thundering-herd problem).

**Q33. What is the circuit-breaker pattern?**  
A control that temporarily stops calls to a failing dependency, allowing it to recover. It typically has closed, open and half-open states.

**Q34. What is the transactional outbox pattern?**  
Write business data and an event/outbox row in the same database transaction. A separate publisher forwards the event to a broker and marks it published. It avoids a non-atomic database-plus-broker dual write.

**Q35. Does the outbox guarantee no duplicate publishes?**  
No. If publishing succeeds and the process crashes before marking the row, it can publish again. Consumers must be idempotent; publisher confirms and row claiming improve reliability.

### Go, Python and API engineering

**Q36. Why Go for the gateway?**  
Go has efficient concurrency, low runtime overhead, straightforward deployment as a static binary, strong networking support and a simple HTTP standard library.

**Q37. Why Python/FastAPI for workers?**  
Python has a productive async ecosystem and FastAPI provides a lightweight service interface and health endpoint. The worker's core role is asynchronous I/O to the broker, database and provider.

**Q38. What is a goroutine?**  
A lightweight concurrent execution unit managed by the Go runtime. Goroutines are cheaper than OS threads but still need lifecycle management and bounded concurrency.

**Q39. What is context cancellation in Go?**  
A context carries deadlines, cancellation signals and request-scoped values. It lets HTTP requests and background loops stop cleanly during shutdown.

**Q40. What is FastAPI?**  
A Python web framework built around type hints and ASGI, supporting async endpoints, validation and automatic OpenAPI documentation. In this project it exposes worker health; the worker consumer runs as a lifespan-managed background task.

**Q41. What is the difference between concurrency and parallelism?**  
Concurrency is structuring multiple tasks so they make progress independently; parallelism is executing multiple tasks at the same instant on multiple compute resources.

**Q42. Why should request bodies be size-limited?**  
To reduce memory exhaustion and denial-of-service risk from oversized payloads. Validation should also cap field lengths and reject unknown fields where appropriate.

### Docker, testing and operations

**Q43. What is Docker?**  
A containerization platform that packages an application and its dependencies into an isolated, reproducible runtime environment.

**Q44. Image vs container?**  
An image is an immutable template; a container is a running instance of an image with its own process and runtime configuration.

**Q45. Why Docker Compose?**  
It defines and runs a multi-container local environment, including service dependencies, ports, environment variables, volumes and health checks.

**Q46. What should be tested?**  
Unit tests for validation and state logic; integration tests for PostgreSQL, Redis and RabbitMQ; failure-path tests for retries/DLQ; and end-to-end tests from submit to terminal status.

**Q47. What metrics would you monitor?**  
Request rate/latency/error rate, accepted messages, queue depth and oldest age, worker throughput, delivery success rate, retry count, DLQ count, provider latency/error rate, DB pool saturation and Redis errors.

**Q48. How would you secure this system?**  
API-key/OAuth authentication, tenant authorization, TLS, encrypted secrets, input validation, per-tenant quotas, PII minimization, audit logs, webhook signing and restricted network access.

**Q49. How would you deploy this?**  
Build immutable images, run migrations as a controlled release step, deploy gateway and workers independently, configure secrets/health checks, use managed PostgreSQL/Redis/RabbitMQ, and monitor rollout/error metrics.

**Q50. What would you improve next?**  
Provider-specific error classification, exponential backoff with jitter, publisher confirms, multiple-publisher row locking, provider idempotency, tenant auth/isolation, webhook callbacks, OpenTelemetry, Prometheus metrics, schema migrations and load/failure testing.

## 5. Failure scenarios to rehearse

1. **PostgreSQL unavailable:** API cannot durably accept a message; return an error rather than falsely returning 202.
2. **RabbitMQ unavailable:** API can still persist the message and outbox row; publisher retries when the broker returns.
3. **Gateway crashes after DB commit:** outbox row remains and a publisher can publish it after restart.
4. **Publisher crashes after publish before marking published:** duplicate broker message is possible; worker/provider idempotency is required.
5. **Worker crashes before ack:** RabbitMQ redelivers the unacknowledged message.
6. **Provider times out:** outcome may be ambiguous—the provider might have accepted the message. Use provider idempotency keys and reconcile where possible.
7. **Provider permanently rejects recipient:** do not retry indefinitely; mark failed/dead-letter based on error classification.
8. **Redis unavailable:** current implementation fails closed with 503. This is a deliberate policy choice; discuss whether production should fail open or use a fallback limiter.
9. **Queue backlog grows:** alert, scale workers carefully, apply provider quotas/backpressure and inspect downstream latency.

## 6. Hands-on exercises before an interview

- Explain every file without reading the code.
- Draw the architecture and message state machine on paper.
- Add API-key authentication and tenant_id to the schema.
- Implement a provider interface and a second fake provider.
- Add exponential retry delay and jitter.
- Add webhook callback delivery with HMAC signatures.
- Write an integration test that submits a message and polls until `sent`.
- Demonstrate duplicate submission and the `409` conflicting-key case.
- Demonstrate a transient failure and a message reaching the DLQ.
- Explain the exact crash window in the outbox publisher and how you mitigate duplicates.

## 7. Honesty checklist

Only claim features that exist in the repository and that you have personally run and understood. This implementation currently includes the mock provider, API validation, Redis fixed-window rate limiting, PostgreSQL message/event/outbox tables, RabbitMQ main/retry/DLQ queues, and Docker Compose. Authentication, real provider integration, webhooks, production observability, full integration tests and hardened multi-replica outbox claiming are future work.
