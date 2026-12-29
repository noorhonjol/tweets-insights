"""Compose import of the Sentiment140 archive, retaining progress on a volume."""
import csv
import io
import signal
import sqlite3
import threading
import zipfile
from datetime import datetime

from main import Tweet, producer

stopping = threading.Event()
signal.signal(signal.SIGTERM, lambda *_: stopping.set())


def commit(db, pending):
    for future in pending:
        future.get(timeout=30)
    db.commit()
    print(f"Published {len(pending)} distinct tweets")
    pending.clear()


def publish(db, rows):
    db.execute("CREATE TABLE IF NOT EXISTS published (id INTEGER PRIMARY KEY)")
    pending = []
    for row in rows:
        if stopping.is_set():
            break
        if not db.execute("INSERT OR IGNORE INTO published VALUES (?)", (int(row[1]),)).rowcount:
            continue
        date = datetime.strptime(row[2], "%a %b %d %H:%M:%S PDT %Y")
        tweet = Tweet(row[1], row[4], row[5], date.isoformat())
        pending.append(producer.send("tweets-topic", value=tweet.to_dict()))
        if len(pending) == 1000:
            commit(db, pending)
            stopping.wait(10)
    if pending:
        commit(db, pending)


try:
    with sqlite3.connect("/state/producer.db") as db, zipfile.ZipFile("archive.zip") as archive:
        with archive.open("training.1600000.processed.noemoticon.csv") as data:
            publish(db, csv.reader(io.TextIOWrapper(data, encoding="latin-1", newline="")))
finally:
    producer.close()
