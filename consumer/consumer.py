import os, sys, json, time
import psycopg2
from logic import validate_event, build_dlt_headers
from confluent_kafka import Consumer, KafkaError, Producer

BOOTSTRAP        = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092,localhost:19093,localhost:19094")
PG_DSN           = os.getenv("POSTGRES_DSN", "postgresql://kafka:kafka@localhost:5433/sink")
POD_NAME         = os.getenv("CONSUMER_NAME", "local-debug")
MAX_RETRIES = 3
PROCESSING_DELAY = int(os.getenv("PROCESSING_DELAY_MS", "100")) / 1000.0

consumer = Consumer({
    "bootstrap.servers":    BOOTSTRAP,
    "group.id":             os.getenv("GROUP_ID", "events-processor"),
    "enable.auto.commit":   False,
    "auto.offset.reset":    "earliest",
    "session.timeout.ms":   10_000,
    "max.poll.interval.ms": 300_000,
})
def on_assign(c, partitions):
    print(f"[{POD_NAME}] assigned: {partitions}", file=sys.stderr)

def on_revoke(c, partitions):
    print(f"[{POD_NAME}] revoking: {partitions}, committing...", file=sys.stderr)
    try:
        c.commit(asynchronous=False)
    except Exception as e:
        print(f"[{POD_NAME}] commit on revoke failed: {e}", file=sys.stderr)


consumer.subscribe(["events"], on_assign=on_assign, on_revoke=on_revoke)

conn = psycopg2.connect(PG_DSN)
conn.autocommit = False

dlt_producer = Producer({
    "bootstrap.servers":  BOOTSTRAP,
    "acks":               "all",
    "enable.idempotence": True,
})


def process_event(event: dict) -> None:
    time.sleep(PROCESSING_DELAY)
    if event.get("payload", {}).get("poison"):
        raise RuntimeError("poison event")

def send_to_dlt(msg, error: Exception) -> None:
    headers = build_dlt_headers(error, msg)
    dlt_producer.produce(
        topic="events.dlt",
        key=msg.key(),
        value=msg.value(),
        headers=headers,
    )
    dlt_producer.flush(timeout=10)
    print(f"[{POD_NAME}] sent to DLT: {msg.topic()}[{msg.partition()}]@{msg.offset()}",
          file=sys.stderr)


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
                f"[{POD_NAME}] attempt {attempt} failed {event.get('event_id')}: {e}",
                file=sys.stderr)
            time.sleep(0.5)

    if success:
        try:
            inserted = write_to_sink(event, msg)
            print(
                f"[{POD_NAME}] {'processed' if inserted else 'duplicate'} "
                f"{event['event_id']}", file=sys.stderr)
            consumer.commit(message=msg, asynchronous=False)
        except Exception as e:
            print(f"[{POD_NAME}] sink failed: {e}", file=sys.stderr)
            send_to_dlt(msg, e)
            consumer.commit(message=msg, asynchronous=False)
    else:
        send_to_dlt(msg, last_err)
        consumer.commit(message=msg, asynchronous=False)