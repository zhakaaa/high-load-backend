"""Kafka consumer: aggregates snippet view events and writes them to Postgres in batches.

Reads never wait for this: the API publishes an event and answers. The consumer commits Kafka
offsets only after the batch is stored, so a crash replays events (at-least-once).
"""
import os
import time
from collections import Counter

import psycopg
from confluent_kafka import Consumer

DATABASE_URL = os.environ.get('DATABASE_URL', 'host=postgres dbname=pastebin user=pastebin password=pastebin')
KAFKA_BOOTSTRAP = os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9092')
BATCH_MAX, BATCH_WAIT_S = 2000, 1.0

consumer = Consumer({'bootstrap.servers': KAFKA_BOOTSTRAP, 'group.id': 'view-counter',
                     'enable.auto.commit': False, 'auto.offset.reset': 'earliest'})
consumer.subscribe(['snippet-views'])


def store(counts, conn):
    with conn.transaction():
        conn.cursor().executemany(
            '''INSERT INTO snippet_views (id, views, updated_at) VALUES (%s, %s, now())
               ON CONFLICT (id) DO UPDATE SET views = snippet_views.views + EXCLUDED.views,
                                              updated_at = now()''',
            sorted(counts.items()))


def main():
    conn = None
    while True:
        messages = consumer.consume(num_messages=BATCH_MAX, timeout=BATCH_WAIT_S)
        counts = Counter(m.value().decode() for m in messages if m.error() is None)
        if not counts:
            continue
        while True:                                  # keep the batch until it is stored
            try:
                conn = conn or psycopg.connect(DATABASE_URL, autocommit=True)
                store(counts, conn)
                break
            except psycopg.Error as error:
                print('db error, retrying:', error, flush=True)
                conn = None
                time.sleep(1)
        consumer.commit(asynchronous=False)
        print(f'stored {sum(counts.values())} views for {len(counts)} snippets', flush=True)


if __name__ == '__main__':
    main()
