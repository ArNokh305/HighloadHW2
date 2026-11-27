import json
import os
import sys
import time

import psycopg2
from confluent_kafka import Producer, Consumer

from logic import validate_event, build_dlt_headers

BOOTSTRAP = os.getenv(
    "BOOTSTRAP_SERVERS",
    "localhost:19092,localhost:19093,localhost:19094"
)

PG_DSN = os.getenv(
    "POSTGRES_DSN",
    "postgresql://kafka:kafka@localhost:5433/sink"
)

POD_NAME = os.getenv("CONSUMER_NAME", "local-debug")

MAX_RETRIES = 3
SINK_MAX_RETRIES = 5
DLT_MAX_RETRIES = 3

PROCESSING_DELAY = (
        int(os.getenv("PROCESSING_DELAY_MS", "100")) / 1000.0
)

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": os.getenv("GROUP_ID", "events-processor"),
    "enable.auto.commit": False,
    "enable.auto.offset.store": False,
    "auto.offset.reset": "earliest",
    "session.timeout.ms": 10_000,
    "max.poll.interval.ms": 300_000,
})


def on_assign(c, partitions):
    print(f"[{POD_NAME}] assigned: {partitions}", file=sys.stderr)


def on_revoke(c, partitions):
    print(f"[{POD_NAME}] revoking: {partitions}", file=sys.stderr)


consumer.subscribe(
    ["events"],
    on_assign=on_assign,
    on_revoke=on_revoke
)


def open_db():
    db = psycopg2.connect(
        PG_DSN,
        connect_timeout=5
    )
    db.autocommit = False
    return db


conn = open_db()


def reconnect_db():
    global conn

    new_conn = open_db()
    old_conn = conn

    conn = new_conn

    try:
        old_conn.close()
    except Exception:
        pass


dlt_producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
    "retries": 10,
})


def process_event(event: dict) -> None:
    time.sleep(PROCESSING_DELAY)

    if event["payload"]["poison"]:
        raise RuntimeError("poison event")


def send_to_dlt(msg, error: Exception) -> bool:
    delivery_errors = []

    def callback(err, delivered_msg):
        if err is not None:
            delivery_errors.append(err)

    try:
        headers = build_dlt_headers(error, msg)
        dlt_producer.produce(
            topic="events.dlt",
            key=msg.key(),
            value=msg.value(),
            headers=headers,
            callback=callback,
        )
        remaining = dlt_producer.flush(timeout=10)
        if remaining > 0 or delivery_errors:
            print(
                f"[{POD_NAME}] DLT delivery failed",
                file=sys.stderr
            )
            return False
        print(
            f"[{POD_NAME}] sent to DLT: "
            f"{msg.topic()}[{msg.partition()}]@{msg.offset()}",
            file=sys.stderr
        )
        return True
    except Exception as e:
        print(
            f"[{POD_NAME}] DLT error: {e}",
            file=sys.stderr
        )
        return False


def send_to_dlt_with_retry(msg, error: Exception) -> bool:
    for attempt in range(1, DLT_MAX_RETRIES + 1):
        if send_to_dlt(msg, error):
            return True
        print(
            f"[{POD_NAME}] DLT attempt "
            f"{attempt}/{DLT_MAX_RETRIES} failed",
            file=sys.stderr
        )
        if attempt < DLT_MAX_RETRIES:
            time.sleep(2)
    return False


def write_to_sink(event: dict, msg) -> bool:
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO events
                (event_id, user_id, seq, event_type, produced_at,
                 pod_name, topic, partition, "offset")
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (event_id) DO NOTHING
        """, (
            event["event_id"],
            event["user_id"],
            event["seq"],
            event["type"],
            event["produced_at"],
            POD_NAME,
            msg.topic(),
            msg.partition(),
            msg.offset(),
        ))
        inserted = cur.rowcount > 0
        if not inserted:
            cur.execute(
                "UPDATE dedup_counter "
                "SET count = count + 1 WHERE id = 1"
            )
        conn.commit()
        return inserted


def write_to_sink_with_retry(event: dict, msg) -> bool:
    last_error = None
    for attempt in range(1, SINK_MAX_RETRIES + 1):
        try:
            return write_to_sink(event, msg)
        except Exception as e:
            last_error = e
            print(
                f"[{POD_NAME}] sink attempt "
                f"{attempt}/{SINK_MAX_RETRIES} failed: {e}",
                file=sys.stderr
            )
            try:
                conn.rollback()
            except Exception:
                pass
            if attempt < SINK_MAX_RETRIES:
                try:
                    reconnect_db()
                except Exception as reconnect_error:
                    print(
                        f"[{POD_NAME}] DB reconnect failed: "
                        f"{reconnect_error}",
                        file=sys.stderr
                    )
                time.sleep(min(2 * attempt, 5))
    raise RuntimeError(
        "PostgreSQL unavailable after retry limit"
    ) from last_error


def stop_without_commit(reason: str):
    print(
        f"[{POD_NAME}] stopping without commit: {reason}",
        file=sys.stderr
    )
    try:
        consumer.close()
    except Exception:
        pass
    sys.exit(1)


def commit_processed(msg):
    try:
        consumer.commit(
            message=msg,
            asynchronous=False
        )
    except Exception as e:
        stop_without_commit(f"offset commit failed: {e}")


while True:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        print(
            f"[{POD_NAME}] Kafka error: {msg.error()}",
            file=sys.stderr
        )
        continue
    try:
        event = json.loads(msg.value().decode("utf-8"))
        validate_event(event)
    except Exception as e:
        print(
            f"[{POD_NAME}] bad event "
            f"{msg.partition()}@{msg.offset()}: {e}",
            file=sys.stderr
        )
        if not send_to_dlt_with_retry(msg, e):
            stop_without_commit("cannot deliver invalid event to DLT")
        commit_processed(msg)
        continue
    success = False
    last_err = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            process_event(event)
            success = True
            break
        except Exception as e:
            last_err = e
            print(
                f"[{POD_NAME}] processing attempt "
                f"{attempt}/{MAX_RETRIES} failed "
                f"{event['event_id']}: {e}",
                file=sys.stderr
            )
            time.sleep(0.5)
    if success:
        try:
            inserted = write_to_sink_with_retry(event, msg)
        except Exception as e:
            stop_without_commit(f"sink retries exhausted: {e}")
        print(
            f"[{POD_NAME}] "
            f"{'processed' if inserted else 'duplicate'} "
            f"{event['event_id']}",
            file=sys.stderr
        )
        commit_processed(msg)
    else:
        if not send_to_dlt_with_retry(msg, last_err):
            stop_without_commit("DLT retries exhausted")
        commit_processed(msg)
