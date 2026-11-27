import os, sys, json, time
from datetime import datetime
from collections import defaultdict

import psycopg2
from confluent_kafka import Consumer, KafkaError, TopicPartition

print(f"{os.getenv('GITHUB_LOGIN', 'unknown')} {datetime.now().isoformat()}")

PG_DSN    = os.getenv("POSTGRES_DSN", "postgresql://kafka:kafka@localhost:5433/sink")
BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092,localhost:19093,localhost:19094")

# --- sink ---
conn = psycopg2.connect(PG_DSN)
cur = conn.cursor()
cur.execute("SELECT user_id, seq FROM events ORDER BY user_id, id")
sink_seqs = defaultdict(set)
for uid, seq in cur.fetchall():
    sink_seqs[uid].add(seq)

cur.execute("SELECT count FROM dedup_counter WHERE id = 1")
dedup = cur.fetchone()[0]

# --- DLT (через assign, не subscribe) ---
consumer = Consumer({
    "bootstrap.servers":    BOOTSTRAP,
    "group.id":             "verify-dlt-reader",
    "enable.auto.commit":   False,
    "auto.offset.reset":    "earliest",
})
meta = consumer.list_topics("events.dlt")
parts = [TopicPartition("events.dlt", p, 0) for p in meta.topics["events.dlt"].partitions]
consumer.assign(parts)

dlt_seqs = defaultdict(set)
empty_polls = 0
deadline = time.time() + 10
while time.time() < deadline and empty_polls < 5:
    msg = consumer.poll(1.0)
    if msg is None:
        empty_polls += 1
        continue
    empty_polls = 0
    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            continue
        print(f"DLT error: {msg.error()}", file=sys.stderr)
        continue
    try:
        e = json.loads(msg.value().decode("utf-8"))
        dlt_seqs[e["user_id"]].add(e["seq"])
    except Exception:
        pass
consumer.close()

# --- 1) пропуски ---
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

# --- 2) dedup ---
print(f"Deduplicated duplicate deliveries: {dedup}")

# --- 3) порядок ---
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