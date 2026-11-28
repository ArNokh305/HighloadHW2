import json
import os
import random
import signal
import sys
import time
import uuid

from confluent_kafka import Producer

from logic import make_event, next_seq, choose_key

PRODUCER_ID = os.getenv("PRODUCER_ID", "1")
BOOTSTRAP = os.getenv(
    "BOOTSTRAP_SERVERS",
    "kafka1:9092,kafka2:9092,kafka3:9092"
)
KEY_MODE = os.getenv("KEY_MODE", "user_id")
RATE = float(os.getenv("RATE", "10"))
NUM_USERS = int(os.getenv("NUM_USERS", "10"))
POISON_RATE = float(os.getenv("POISON_RATE", "0.02"))
INSTANCE_ID = str(uuid.uuid4())[:8]

user_ids = [
    f"user-{PRODUCER_ID}-{INSTANCE_ID}-{i}"
    for i in range(1, NUM_USERS + 1)
]
seq_state = {uid: 0 for uid in user_ids}


def error_cb(err):
    print(f"[producer-{PRODUCER_ID}] Kafka error: {err}", file=sys.stderr)


def delivery_report(err, msg):
    if err is not None:
        print(f"[producer-{PRODUCER_ID}] Delivery failed: {err}",
              file=sys.stderr)


def send_event(event, key):
    value = json.dumps(event)
    while True:
        try:
            producer.produce(
                topic="events",
                key=key,
                value=value,
                callback=delivery_report,
            )
            producer.poll(0)
            return True
        except BufferError:
            if not running:
                print(
                    f"[producer-{PRODUCER_ID}] "
                    "Shutdown before event entered Kafka buffer",
                    file=sys.stderr
                )
                return False
            print(
                f"[producer-{PRODUCER_ID}] "
                "Kafka buffer is full. Waiting...",
                file=sys.stderr
            )
            producer.poll(0.1)


producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
    "retries": 10,
    "linger.ms": 10,
    "error_cb": error_cb,
})

running = True


def on_sigterm(sig, frame):
    global running
    running = False
    print(
        f"[producer-{PRODUCER_ID}] SIGTERM received",
        file=sys.stderr
    )


signal.signal(signal.SIGTERM, on_sigterm)
signal.signal(signal.SIGINT, on_sigterm)

start = time.time()
sent = 0

while running:
    uid = random.choice(user_ids)
    seq = next_seq(seq_state, uid)
    is_poison = random.random() < POISON_RATE
    event = make_event(uid, seq, poison=is_poison)
    key = choose_key(uid, KEY_MODE)
    if not send_event(event, key):
        break
    sent += 1
    target = start + sent / RATE
    delay = target - time.time()
    if delay > 0:
        time.sleep(delay)

remaining = producer.flush(timeout=60)

if remaining > 0:
    print(
        f"[producer-{PRODUCER_ID}] "
        f"ERROR: {remaining} messages "
        f"were not delivered before shutdown",
        file=sys.stderr
    )
    sys.exit(1)

print(
    f"[producer-{PRODUCER_ID}] "
    "All buffered messages delivered",
    file=sys.stderr
)
