"""Simulated SMS receipts for distributed-cpaas-messaging-gateway.
From the project root, run python3 delivery_demo.py setup, then
docker compose up -d --build, then python3 delivery_demo.py demo.
Use 'receipt UUID' to simulate an individual receipt. No SMS is sent.
"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.request
import uuid

WORKER = Path("worker/app.py")
API = Path("internal/httpapi/handler.go")
SCHEMA = Path("db/init.sql")
OLD = "('queued','processing','retrying','sent','failed','dead_letter')"
NEW = OLD[:-1] + ",'delivered')"
MIGRATION = f"""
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
                    "ADD CONSTRAINT messages_status_check CHECK (status IN {NEW})"
                )

"""
def once(text, old, new):
    if text.count(old) != 1:
        raise SystemExit("Unexpected source version. Cannot match " + repr(old))
    return text.replace(old, new)

def transform(worker, api, schema):
    if "pg_advisory_xact_lock(7342188)" in worker and NEW in schema and "receipt-v1" in api:
        return worker, api, schema
    if "provider = MockProvider()" not in worker or "live_sms(" in worker:
        raise SystemExit("Requires the original mock worker.")
    worker = once(worker, '("sent", "failed", "dead_letter")',
                  '("sent", "delivered", "failed", "dead_letter")')
    worker = once(worker, '    connection = await aio_pika.connect_robust(',
                  MIGRATION + '    connection = await aio_pika.connect_robust(')
    worker = once(worker, 'log.info("Delivered %s", message_id)',
                  'log.info("Mock provider accepted %s", message_id)')
    compile(worker, str(WORKER), "exec")
    schema = once(schema, OLD, NEW)
    api = once(api, 'cacheKey := "message:" + id', 'cacheKey := "message:receipt-v1:" + id')
    # Only cache final states. No stale queued/processing/sent entries on the new key.
    anchor = re.search(r'(?m)^([ \t]*)// 3\. Store the message in Redis for 30 seconds', api)
    if not anchor:
        raise SystemExit("Unexpected cache implementation")
    indent = anchor[1]
    api = api[:anchor.start()] + indent + """// Cache only final states so a receipt is immediately visible.
    if m.Status != "delivered" && m.Status != "dead_letter" && m.Status != "failed" {
        write(w, 200, m)
        return
    }
""" + api[anchor.end():]
    return worker, api, schema

def setup():
    paths = [WORKER, API, SCHEMA]
    if not all(p.is_file() for p in paths):
        raise SystemExit("Open Terminal in the folder containing docker-compose.yml and worker/app.py.")
    before = tuple(p.read_text() for p in paths)
    after = transform(*before)
    if before == after:
        print("Already installed.")
        return
    backup = Path(".delivery-backup")
    backup.mkdir(exist_ok=False)
    for path, data in zip(paths, before):
        (backup / (path.name + ".bak")).write_text(data)
    for path, data in zip(paths, after):
        path.write_text(data)
    print("Updated worker, database schema and Go API. Original files in .delivery-backup/")
    print("Start with docker compose up -d --build")

RECEIPT = """
import asyncio, asyncpg, os, sys, uuid
async def receive(mid):
    db = await asyncpg.connect(os.environ["DATABASE_URL"])
    try:
        async with db.transaction():
            row = await db.fetchrow(
                "SELECT status,channel,provider_message_id FROM messages WHERE id=$1 FOR UPDATE",mid)
            if not row or row["channel"] != "sms" or not (row["provider_message_id"] or "").startswith("mock-"):
                raise SystemExit("Requires an existing, mock-accepted SMS.")
            if row["status"] == "delivered":
                print("Duplicate receipt ignored.")
                return
            if row["status"] != "sent":
                raise SystemExit("Only a sent SMS can receive a simulated delivery receipt.")
            await db.execute("UPDATE messages SET status='delivered',updated_at=NOW() WHERE id=$1", mid)
            await db.execute(
                "INSERT INTO delivery_events(message_id,event_type,detail) VALUES($1,$2,$3)",
                mid, "delivered", "SIMULATION ONLY: manual mock SMS receipt")
            print("Mock receipt recorded.")
    finally:
        await db.close()
asyncio.run(receive(uuid.UUID(sys.argv[1])))
"""
def receipt(mid):
    subprocess.run(["docker","compose","exec","-T","worker","python","-",str(uuid.UUID(mid))],
                   input=RECEIPT, text=True, check=True)

def request(path, payload=None):
    url = "http://localhost:8080/v1/messages" + path
    req = urllib.request.Request(url)
    if payload:
        req.add_header("Content-Type", "application/json")
        req.add_header("Idempotency-Key", "receipt-demo-" + str(uuid.uuid4()))
        req.data = json.dumps(payload).encode()
    with urllib.request.urlopen(req, timeout=5) as response:
        return json.load(response)

def show(mid):
    data = request("/" + mid)
    return data.get("status", data.get("Status"))

def demo():
    if "provider = MockProvider()" not in WORKER.read_text() or "receipt-v1" not in API.read_text():
        raise SystemExit("Install this in the mock project and rebuild the services first.")
    mid = str(uuid.UUID(request("",dict(channel="sms",recipient="+12025550142",
                                        body="Demo order confirmed"))["id"]))
    print("Message ID",mid)
    for _ in range(60):
        state = show(mid)
        if state == "sent":
            break
        if state in ("dead_letter","failed"):
            raise SystemExit("Mock submission failed.")
        time.sleep(.5)
    else:
        raise SystemExit("No sent status yet. Check docker compose logs worker.")
    print("✓ sent     The simulator accepted the SMS.")
    input("Press Enter to simulate the phone receiving it. ")
    receipt(mid)
    if show(mid) != "delivered":
        raise SystemExit("Receipt not visible. Check that the gateway was rebuilt.")
    print("✓✓ delivered     Simulated receipt confirmed through the API.")
    print("Event history",json.dumps(request("/"+mid+"/events"),indent=2))

if __name__ == "__main__":
    args = sys.argv[1:]
    if args == ["setup"]:
        setup()
    elif args == ["demo"]:
        demo()
    elif len(args)==2 and args[0]=="receipt":
        receipt(args[1])
    else:
        print(__doc__)
