import json
from datetime import datetime, timedelta, timezone
import asyncio
import hashlib
import os
import aio_pika

from src.db import (
    get_connection,
    init_db,
    is_message_processed,
    mark_company_struck_off,
    mark_message_processed,
    save_quarantine,
    upsert_company,
)
from src.embedder import build_company_text, embed_texts, load_model

# clean and also validate raw message
MALAYSIA_TZ = timezone(timedelta(hours=8))


def clean_optional_text(value):
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    if cleaned == "":
        return None
    return cleaned


def parse_timestamp(value):
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = value
        if seconds > 1_000_000_000_000:
            seconds = seconds / 1000.0
        return datetime.fromtimestamp(seconds, tz=timezone.utc)

    if not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.strip())
    except ValueError:
        return None

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=MALAYSIA_TZ)
    return dt


def parse_event(raw_body):
    # parse JSON text
    try:
        record = json.loads(raw_body)
    except json.JSONDecodeError:
        return {"ok": False, "reason": "bad_json"}

    if not isinstance(record, dict):
        return {"ok": False, "reason": "not_a_dict"}

    # clean registrationNumber (fixes any lowercase and spaces)
    raw_reg = record.get("registrationNumber")
    reg_number = clean_optional_text(raw_reg)
    if reg_number is None:
        return {"ok": False, "reason": "missing_registration_number"}
    reg_number = reg_number.upper()

    # parse updatedAt (adds +08:00 if missing timezone)
    updated_at = parse_timestamp(record.get("updatedAt"))
    if updated_at is None:
        return {"ok": False, "reason": "invalid_updated_at"}

    # handle company-struck-off events
    event_type = record.get("type")
    if event_type == "company-struck-off":
        return {
            "ok": True,
            "kind": "struck_off",
            "registration_number": reg_number,
            "updated_at": updated_at,
        }

    # 5. Handle company-upserted events
    if event_type == "company-upserted":
        data = record.get("data")
        if not isinstance(data, dict):
            return {"ok": False, "reason": "invalid_data_field"}

        company_name = clean_optional_text(data.get("companyName"))
        if company_name is None:
            return {"ok": False, "reason": "missing_company_name"}

        state = clean_optional_text(data.get("state"))
        if state is not None:
            state = state.title()

        company = {
            "registration_number": reg_number,
            "company_name": company_name,
            "nature_of_business": clean_optional_text(data.get("natureOfBusiness")),
            "industry": clean_optional_text(data.get("industry")),
            "state": state,
            "updated_at": updated_at,
        }
        return {"ok": True, "kind": "upsert", "company": company}

    return {"ok": False, "reason": "unknown_event_type"}



# Then connect to RabbitMQ pull small batches, embed, save to postgres and then send ack
def get_message_id(msg):
    if msg.message_id:
        return msg.message_id
    return hashlib.sha256(msg.body).hexdigest()


def process_batch(conn, model, batch):
    seen_in_batch = set()
    upserts = []
    texts_to_embed = []

    stats = {
        "upserted": 0,
        "struck_off": 0,
        "quarantined": 0,
        "duplicates": 0,
    }

    with conn.cursor() as cur:
        # sort every message in the batch
        for msg in batch:
            msg_id = get_message_id(msg)
            raw_body = msg.body.decode("utf-8", errors="replace")

            if msg_id in seen_in_batch or is_message_processed(cur, msg_id):
                stats["duplicates"] = stats["duplicates"] + 1
                continue
            seen_in_batch.add(msg_id)

            parsed = parse_event(raw_body)

            if not parsed["ok"]:
                save_quarantine(cur, msg_id, parsed["reason"], raw_body)
                mark_message_processed(cur, msg_id)
                stats["quarantined"] = stats["quarantined"] + 1
            elif parsed["kind"] == "struck_off":
                mark_company_struck_off(
                    cur,
                    parsed["registration_number"],
                    parsed["updated_at"],
                )
                mark_message_processed(cur, msg_id)
                stats["struck_off"] = stats["struck_off"] + 1
            elif parsed["kind"] == "upsert":
                company = parsed["company"]
                text = build_company_text(company)
                upserts.append((msg_id, company, text))
                if text is not None:
                    texts_to_embed.append(text)

        # embed all valid companies in a fast CPU call
        vectors = embed_texts(model, texts_to_embed)

        # then save all embedded companies into Postgres
        vec_index = 0
        for msg_id, company, text in upserts:
            if text is not None:
                embedding = vectors[vec_index]
                vec_index = vec_index + 1
            else:
                embedding = None

            upsert_company(cur, company, embedding)
            mark_message_processed(cur, msg_id)
            stats["upserted"] = stats["upserted"] + 1

    conn.commit()
    return stats

QUEUE_NAME = "company-events"
BATCH_SIZE = 32


def get_rabbitmq_url():
    port = os.environ.get("RABBITMQ_PORT", "5672")
    default_url = f"amqp://guest:guest@localhost:{port}/"
    return os.environ.get("RABBITMQ_URL", default_url)


async def run_consumer():
    init_db()
    conn = get_connection()
    model = load_model()

    rabbit_url = get_rabbitmq_url()
    print("Connecting to RabbitMQ:", rabbit_url)
    connection = await aio_pika.connect_robust(rabbit_url)

    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=BATCH_SIZE)

        # Must match the registry team's queue (durable, no extra arguments)
        queue = await channel.declare_queue(QUEUE_NAME, durable=True)
        print("Listening on queue:", QUEUE_NAME)

        total_processed = 0

        while True:
            batch = []
            for _ in range(BATCH_SIZE):
                msg = await queue.get(no_ack=False, fail=False)
                if msg is None:
                    break
                batch.append(msg)

            if len(batch) == 0:
                await asyncio.sleep(0.5)
                continue

            try:
                stats = process_batch(conn, model, batch)

                for msg in batch:
                    await msg.ack()

                total_processed = total_processed + len(batch)
                print(
                    "Batch done | total:",
                    total_processed,
                    "| stats:",
                    stats,
                )
            except Exception as err:
                conn.rollback()
                print("Batch failed, returning messages to queue:", err)
                for msg in batch:
                    await msg.nack(requeue=True)
                await asyncio.sleep(1.0)


if __name__ == "__main__":
    try:
        asyncio.run(run_consumer())
    except KeyboardInterrupt:
        print("\nConsumer stopped cleanly.")