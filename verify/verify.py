import json
import os
import sys
from collections import defaultdict
from datetime import datetime

import psycopg2
from confluent_kafka import Consumer, KafkaError, TopicPartition

print(
    f"{os.getenv('GITHUB_LOGIN', 'unknown')} {datetime.now().isoformat()}")

PG_DSN = os.getenv("POSTGRES_DSN",
                   "postgresql://kafka:kafka@localhost:5433/sink")
BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS",
                      "localhost:19092,localhost:19093,localhost:19094")

conn = psycopg2.connect(PG_DSN)
cur = conn.cursor()
cur.execute("SELECT user_id, seq FROM events ORDER BY user_id, id")
sink_seqs = defaultdict(set)
for uid, seq in cur.fetchall():
    sink_seqs[uid].add(seq)
cur.execute("SELECT count FROM dedup_counter WHERE id = 1")
dedup_row = cur.fetchone()
dedup = dedup_row[0] if dedup_row else 0
consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "verify-dlt-reader",
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest",
})
meta = consumer.list_topics("events.dlt", timeout=10)
topic_meta = meta.topics.get("events.dlt")
if topic_meta is None:
    raise RuntimeError("Topic events.dlt not found")
dlt_seqs = defaultdict(set)
targets = {}
positions = {}
assignments = []
for partition_id in sorted(topic_meta.partitions):
    tp = TopicPartition("events.dlt", partition_id)
    low, high = consumer.get_watermark_offsets(
        tp,
        timeout=10
    )
    positions[partition_id] = low
    targets[partition_id] = high
    if low < high:
        assignments.append(
            TopicPartition("events.dlt", partition_id, low)
        )
if assignments:
    consumer.assign(assignments)
while any(
        positions[p] < targets[p]
        for p in targets
):
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            continue
        raise RuntimeError(f"DLT Kafka error: {msg.error()}")
    partition_id = msg.partition()
    if msg.offset() >= targets[partition_id]:
        continue
    try:
        event = json.loads(msg.value().decode("utf-8"))
        dlt_seqs[event["user_id"]].add(event["seq"])
    except Exception as e:
        print(
            f"Invalid DLT message: {e}",
            file=sys.stderr
        )
    positions[partition_id] = max(
        positions[partition_id],
        msg.offset() + 1
    )
consumer.close()

all_users = set(sink_seqs) | set(dlt_seqs)
gaps = []
for uid in all_users:
    combined = sink_seqs.get(uid, set()) | dlt_seqs.get(uid, set())
    if not combined:
        continue
    missing = set(range(1, max(combined) + 1)) - combined
    if missing:
        gaps.append((uid, sorted(missing)))

print(f"Seq gaps: {len(gaps)} user(s)")
for uid, missing in gaps[:10]:
    print(f"  {uid}: missing {missing}")

print(f"Deduplicated duplicate deliveries: {dedup}")

cur.execute("SELECT user_id, seq FROM events ORDER BY user_id, id")
rows = defaultdict(list)
for uid, seq in cur.fetchall():
    rows[uid].append(seq)

violations = 0
for uid, seqs in rows.items():
    max_seen = 0
    for s in seqs:
        if s < max_seen:
            violations += 1
        else:
            max_seen = s
print(f"Order violations (lower seq after higher seq): {violations}")

conn.close()
