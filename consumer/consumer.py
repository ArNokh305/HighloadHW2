import os, sys, json, time
from confluent_kafka import Consumer
import psycopg2
from logic import validate_event

BOOTSTRAP        = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092,localhost:19093,localhost:19094")
PG_DSN           = os.getenv("POSTGRES_DSN", "postgresql://kafka:kafka@localhost:5433/sink")
POD_NAME         = os.getenv("CONSUMER_NAME", "local-debug")
PROCESSING_DELAY = int(os.getenv("PROCESSING_DELAY_MS", "100")) / 1000.0

consumer = Consumer({
    "bootstrap.servers":    BOOTSTRAP,
    "group.id":             os.getenv("GROUP_ID", "events-processor"),
    "enable.auto.commit":   False,
    "auto.offset.reset":    "earliest",
    "session.timeout.ms":   10_000,
    "max.poll.interval.ms": 300_000,
})
consumer.subscribe(["events"])

conn = psycopg2.connect(PG_DSN)
conn.autocommit = False


def process_event(event: dict) -> None:
    time.sleep(PROCESSING_DELAY)


def write_to_sink(event: dict, msg) -> bool:
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO events
                (event_id, user_id, seq, event_type, produced_at,
                 pod_name, topic, partition, "offset")
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (event_id) DO NOTHING
        """, (
            event["event_id"], event["user_id"], event["seq"],
            event["type"], event["produced_at"], POD_NAME,
            msg.topic(), msg.partition(), msg.offset(),
        ))
        inserted = cur.rowcount > 0
        if not inserted:
            cur.execute("UPDATE dedup_counter SET count = count + 1 WHERE id = 1")
        conn.commit()
        return inserted


while True:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        print(f"[{POD_NAME}] kafka error: {msg.error()}", file=sys.stderr)
        continue
    try:
        event = json.loads(msg.value().decode("utf-8"))
        validate_event(event)
    except Exception as e:
        print(f"[{POD_NAME}] bad event {msg.partition()}@{msg.offset()}: {e}", file=sys.stderr)
        consumer.commit(message=msg, asynchronous=False)
        continue
    process_event(event)
    inserted = write_to_sink(event, msg)
    print(f"[{POD_NAME}] {'processed' if inserted else 'duplicate'} {event['event_id']}",
          file=sys.stderr)
    consumer.commit(message=msg, asynchronous=False)