"""Publish distinct Sentiment140 tweets from a local CSV to Kafka."""
import csv
import json
import os
import random
import signal
import sqlite3
import threading
from datetime import datetime
from pathlib import Path

from kafka import KafkaProducer

CSV_PATH = Path(__file__).with_name("training.1600000.processed.noemoticon.csv")
DB_PATH = os.getenv("PRODUCER_DB", str(CSV_PATH.with_name("producer.db")))


def commit(db, pending):
    # Save IDs only after Kafka acknowledges every message in the batch.
    for future in pending:
        future.get(timeout=30)
    db.commit()
    print(f"Published {len(pending)} distinct tweets")
    pending.clear()


def publish(db, rows, producer, stopping):
    db.execute("CREATE TABLE IF NOT EXISTS published (id INTEGER PRIMARY KEY)")
    pending = []
    for row in rows:
        if stopping.is_set():
            break
        tweet_id = int(row[1])
        if not db.execute("INSERT OR IGNORE INTO published VALUES (?)", (tweet_id,)).rowcount:
            continue
        tweet = {
            "id": tweet_id,
            "date": datetime.strptime(row[2], "%a %b %d %H:%M:%S PDT %Y").isoformat(),
            "user": row[4],
            "text": row[5],
            "retweets": random.randrange(10),
        }
        pending.append(producer.send("tweets-topic", value=tweet))
        if len(pending) == 1000:
            commit(db, pending)
            stopping.wait(10)
    if pending:
        commit(db, pending)


def main():
    stopping = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    signal.signal(signal.SIGINT, lambda *_: stopping.set())
    with CSV_PATH.open(encoding="latin-1", newline="") as data, sqlite3.connect(DB_PATH) as db:
        producer = KafkaProducer(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        )
        try:
            publish(db, csv.reader(data), producer, stopping)
        finally:
            producer.close()


if __name__ == "__main__":
    main()
