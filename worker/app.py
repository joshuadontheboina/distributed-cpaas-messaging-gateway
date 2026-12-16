import asyncio, json, logging, os, uuid
from contextlib import asynccontextmanager
from fastapi import FastAPI
import aio_pika
import asyncpg

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("cpaas-worker")
DATABASE_URL = os.getenv("DATABASE_URL", "postgres://cpaas:cpaas@localhost:5432/cpaas")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))

class MockProvider:
    """Deterministic provider simulator. Addresses containing 'fail' simulate failure."""
    async def send(self, channel: str, recipient: str, body: str, subject=None):
        await asyncio.sleep(0.15)
        if "fail" in recipient.lower():
            raise RuntimeError("simulated transient provider failure")
        return {"provider_message_id": f"mock-{abs(hash((channel, recipient, body))) % 10**12}"}

pool = None
connection = None
channel = None
dlx = None
retry_exchange = None
provider = MockProvider()

async def record_event(conn, message_id, event_type, detail=None):
    await conn.execute("INSERT INTO delivery_events(message_id,event_type,detail) VALUES($1,$2,$3)", message_id, event_type, detail)

async def handle_message(message: aio_pika.IncomingMessage):
    async with message.process(requeue=False):
        payload = json.loads(message.body)
        message_id = uuid.UUID(payload["message_id"])

        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT id,channel,recipient,subject,body,status,attempts,max_attempts "
                "FROM messages WHERE id=$1 FOR UPDATE",
                message_id
            )

            if not row:
                log.error("Unknown message %s", message_id)
                return

            if row["status"] in ("sent", "delivered", "failed", "dead_letter"):
                log.info("Skipping terminal message %s", message_id)
                return

            attempt = row["attempts"] + 1

            await conn.execute(
                "UPDATE messages SET status='processing',attempts=$2,updated_at=NOW() WHERE id=$1",
                message_id, attempt
            )
            await record_event(conn, message_id, "processing", f"Attempt {attempt}")

        try:
            result = await provider.send(
                row["channel"], row["recipient"], row["body"], row["subject"]
            )

            async with pool.acquire() as conn:
                await conn.execute(
                    "UPDATE messages SET status='sent',provider_message_id=$2,last_error=NULL,updated_at=NOW() WHERE id=$1",
                    message_id, result["provider_message_id"]
                )
                await record_event(conn, message_id, "sent", "Mock provider accepted message")

            log.info("Mock provider accepted %s", message_id)

        except Exception as exc:
            async with pool.acquire() as conn:
                if attempt >= min(row["max_attempts"], MAX_ATTEMPTS):
                    await conn.execute(
                        "UPDATE messages SET status='dead_letter',last_error=$2,updated_at=NOW() WHERE id=$1",
                        message_id, str(exc)
                    )
                    await record_event(conn, message_id, "dead_letter", str(exc))

                    await dlx.publish(
                        aio_pika.Message(
                            body=json.dumps(payload).encode(),
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT
                        ),
                        routing_key="messages.dead"
                    )

                else:
                    await conn.execute(
                        "UPDATE messages SET status='retrying',last_error=$2,updated_at=NOW() WHERE id=$1",
                        message_id, str(exc)
                    )
                    await record_event(conn, message_id, "retry_scheduled", str(exc))

                    await retry_exchange.publish(
                        aio_pika.Message(
                            body=json.dumps(payload).encode(),
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT
                        ),
                        routing_key="retry"
                    )

            log.warning(
                "Delivery attempt %s failed for %s: %s",
                attempt, message_id, exc
            )

@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool, connection, channel, dlx, retry_exchange

    pool = await asyncpg.create_pool(
        DATABASE_URL, min_size=1, max_size=10
    )


    # Upgrade existing databases once, including previously created Docker volumes.
    async with pool.acquire() as db:
        async with db.transaction():
            await db.execute("SELECT pg_advisory_xact_lock(7342188)")
            check = await db.fetchval(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE conrelid='messages'::regclass AND conname='messages_status_check'"
            )
            if not check:
                raise RuntimeError("Expected messages_status_check in the project database")
            if "'delivered'" not in check:
                await db.execute(
                    "ALTER TABLE messages DROP CONSTRAINT messages_status_check, "
                    "ADD CONSTRAINT messages_status_check CHECK (status IN ('queued','processing','retrying','sent','failed','dead_letter','delivered'))"
                )

    connection = await aio_pika.connect_robust(RABBITMQ_URL)
    channel = await connection.channel()
    await channel.set_qos(prefetch_count=10)

    exchange = await channel.declare_exchange(
        "messages", aio_pika.ExchangeType.DIRECT, durable=True
    )

    dlx = await channel.declare_exchange(
        "messages.dlx", aio_pika.ExchangeType.DIRECT, durable=True
    )

    retry_exchange = await channel.declare_exchange(
        "messages.retry.exchange", aio_pika.ExchangeType.DIRECT, durable=True
    )

    main = await channel.declare_queue(
        "messages.main",
        durable=True,
        arguments={
            "x-dead-letter-exchange": "messages.dlx",
            "x-dead-letter-routing-key": "messages.dead"
        }
    )
    await main.bind(exchange, routing_key="message")

    dead = await channel.declare_queue("messages.dead", durable=True)
    await dead.bind(dlx, routing_key="messages.dead")

    retry = await channel.declare_queue(
        "messages.retry",
        durable=True,
        arguments={
            "x-message-ttl": 5000,
            "x-dead-letter-exchange": "messages",
            "x-dead-letter-routing-key": "message"
        }
    )
    await retry.bind(retry_exchange, routing_key="retry")

    await main.consume(handle_message)

    log.info("Worker consuming messages")

    yield

    await connection.close()
    await pool.close()

app = FastAPI(title="CPaaS Worker", version="1.0.0", lifespan=lifespan)
@app.get("/health")
async def health(): return {"status":"ok", "service":"worker"}
