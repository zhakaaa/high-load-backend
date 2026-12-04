"""SIS 4 — Pastebin API: caching, Kafka view events and resilience patterns.

Same contract as SIS 1/2/3: immutable snippets, Idempotency-Key on create, TTL 60 s – 30 days,
reads return 404 after expiry. New in SIS 4:
  * L1 in-process cache + L2 Redis, cache-aside, TTL = min(time left, cap) with ±10 % jitter
  * negative cache (404) for 30 s, single-flight per key on a cache miss
  * every successful read publishes a view event to Kafka (fire-and-forget)
  * timeouts (Redis 50 ms, DB 80 ms), circuit breakers, bulkhead (pool), load shedding (503)
"""
import json
import os
import random
import secrets
import string
import threading
import time
import uuid
from collections import OrderedDict
from datetime import datetime, timedelta, timezone

import psycopg
import redis
from confluent_kafka import Producer
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse, PlainTextResponse
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic import BaseModel

# ---------------------------------------------------------------- settings
DATABASE_URL = os.environ.get('DATABASE_URL', 'host=postgres dbname=pastebin user=pastebin password=pastebin')
REDIS_HOST = os.environ.get('REDIS_HOST', 'redis')
KAFKA_BOOTSTRAP = os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9092')
CACHE_MODE = os.environ.get('CACHE_MODE', 'l1+redis')          # none | redis | l1+redis
POOL_SIZE = int(os.environ.get('POOL_SIZE', '5'))
MAX_IN_FLIGHT = int(os.environ.get('MAX_IN_FLIGHT', '64'))
POD = os.environ.get('HOSTNAME', 'local')
SINGLE_FLIGHT = os.environ.get('SINGLE_FLIGHT', '1') == '1'
SIMULATED_DB_DELAY_MS = int(os.environ.get('SIMULATED_DB_DELAY_MS', '0'))   # fault injection for experiments only
LEGACY_MIDDLEWARE = os.environ.get('LEGACY_MIDDLEWARE', '0') == '1'           # "before" of the bottleneck experiment

REDIS_TIMEOUT_S = 0.050
DB_READ_TIMEOUT_MS = 80
POOL_WAIT_S = 0.050
L1_MAX_ITEMS, L1_TTL_CAP_S = 10_000, 30
REDIS_TTL_CAP_S, REDIS_MAX_BYTES = 600, 128 * 1024
NEGATIVE_TTL_S = 30
MIN_TTL, MAX_TTL, DEFAULT_TTL = 60, 30 * 86400, 7 * 86400
MAX_BYTES = 1_048_576
ALPHABET = string.ascii_letters + string.digits
NOT_FOUND = {'__not_found__': True}

# ---------------------------------------------------------------- metrics (per pod)
METRICS = {k: 0 for k in ('requests', 'l1_hits', 'redis_hits', 'redis_errors', 'db_reads', 'db_errors',
                          'not_found', 'coalesced', 'shed_503', 'shed_in_flight', 'shed_pool', 'shed_db_breaker',
                          'db_unavailable', 'breaker_open_redis', 'breaker_open_db', 'kafka_sent', 'kafka_dropped',
                          'creates', 'server_over_100ms', 'server_max_ms', 'kafka_produce_errors')}
_metrics_lock = threading.Lock()


def inc(name, n=1):
    with _metrics_lock:
        METRICS[name] += n


# ---------------------------------------------------------------- circuit breaker
class CircuitBreaker:
    """closed -> (N consecutive failures) -> open for `reset_s` -> half-open: one trial call."""

    def __init__(self, name, failures=5, reset_s=5.0):
        self.name, self.failures, self.reset_s = name, failures, reset_s
        self.count, self.opened_at, self.trial = 0, None, False
        self.lock = threading.Lock()

    def allow(self):
        with self.lock:
            if self.opened_at is None:
                return True
            if time.monotonic() - self.opened_at >= self.reset_s and not self.trial:
                self.trial = True          # half-open: let exactly one request test the dependency
                return True
            return False

    def success(self):
        with self.lock:
            self.count, self.opened_at, self.trial = 0, None, False

    def failure(self):
        with self.lock:
            self.count += 1
            self.trial = False
            if self.count >= self.failures:
                self.opened_at = time.monotonic()

    @property
    def state(self):
        return 'closed' if self.opened_at is None else 'open'


redis_breaker = CircuitBreaker('redis')
db_breaker = CircuitBreaker('db')

# ---------------------------------------------------------------- L1 cache
class L1Cache:
    def __init__(self, max_items):
        self.max_items, self.data, self.lock = max_items, OrderedDict(), threading.Lock()

    def get(self, key):
        with self.lock:
            item = self.data.get(key)
            if item is None:
                return None
            value, expires = item
            if expires <= time.monotonic():
                del self.data[key]
                return None
            self.data.move_to_end(key)
            return value

    def set(self, key, value, ttl_s):
        if ttl_s <= 0:
            return
        with self.lock:
            self.data[key] = (value, time.monotonic() + ttl_s)
            self.data.move_to_end(key)
            while len(self.data) > self.max_items:
                self.data.popitem(last=False)

    def clear(self):
        with self.lock:
            self.data.clear()


l1 = L1Cache(L1_MAX_ITEMS)

# ---------------------------------------------------------------- clients
pool = ConnectionPool(DATABASE_URL, min_size=POOL_SIZE, max_size=POOL_SIZE, open=False,
                      kwargs={'autocommit': True,
                              'options': f'-c statement_timeout={DB_READ_TIMEOUT_MS}'})
rds = redis.Redis(host=REDIS_HOST, socket_timeout=REDIS_TIMEOUT_S, socket_connect_timeout=REDIS_TIMEOUT_S,
                  decode_responses=True, max_connections=64)
producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP, 'linger.ms': 50, 'acks': 1,
                     'message.timeout.ms': 10_000, 'queue.buffering.max.messages': 100_000,
                     'socket.timeout.ms': 2000})


def _kafka_poll_loop():
    while True:
        producer.poll(0.5)


def _kafka_delivery(err, _msg):
    inc('kafka_dropped' if err else 'kafka_sent')


app = FastAPI(title='SIS4 Pastebin')


@app.on_event('startup')
def startup():
    pool.open(wait=False)
    threading.Thread(target=_kafka_poll_loop, daemon=True).start()


# ---------------------------------------------------------------- load shedding (bulkhead for the whole pod)
_in_flight = 0
_in_flight_lock = threading.Lock()


class LoadShedding:
    """Pure ASGI middleware: at most MAX_IN_FLIGHT API requests per pod, otherwise 503 at once.

    A plain ASGI class instead of @app.middleware('http'): the decorator wraps every request in extra
    tasks and streams, which in SIS 4 measurements cost more than the handler itself.
    """

    def __init__(self, inner):
        self.inner = inner

    async def __call__(self, scope, receive, send):
        global _in_flight
        path = scope.get('path', '')
        if scope['type'] != 'http' or not (path.startswith('/v1/') or path.startswith('/s/')):
            return await self.inner(scope, receive, send)
        with _in_flight_lock:
            shed = _in_flight >= MAX_IN_FLIGHT
            if not shed:
                _in_flight += 1
        if shed:
            inc('shed_503')
            inc('shed_in_flight')
            response = JSONResponse({'detail': 'overloaded, retry later'}, status_code=503,
                                    headers={'Retry-After': '1'})
            return await response(scope, receive, send)
        started = time.perf_counter()
        try:
            await self.inner(scope, receive, send)
        finally:
            elapsed_ms = (time.perf_counter() - started) * 1000
            with _in_flight_lock:
                _in_flight -= 1
            with _metrics_lock:                     # server-side latency, to tell app stalls from VM stalls
                if elapsed_ms > 100:
                    METRICS['server_over_100ms'] += 1
                METRICS['server_max_ms'] = max(METRICS['server_max_ms'], int(elapsed_ms))


if LEGACY_MIDDLEWARE:
    @app.middleware('http')                         # the first version: same logic through BaseHTTPMiddleware
    async def legacy_shedding(request, call_next):
        global _in_flight
        if not (request.url.path.startswith('/v1/') or request.url.path.startswith('/s/')):
            return await call_next(request)
        with _in_flight_lock:
            shed = _in_flight >= MAX_IN_FLIGHT
            if not shed:
                _in_flight += 1
        if shed:
            inc('shed_503')
            inc('shed_in_flight')
            return JSONResponse({'detail': 'overloaded, retry later'}, status_code=503, headers={'Retry-After': '1'})
        started = time.perf_counter()
        try:
            return await call_next(request)
        finally:
            elapsed_ms = (time.perf_counter() - started) * 1000
            with _in_flight_lock:
                _in_flight -= 1
            with _metrics_lock:
                if elapsed_ms > 100:
                    METRICS['server_over_100ms'] += 1
                METRICS['server_max_ms'] = max(METRICS['server_max_ms'], int(elapsed_ms))
else:
    app.add_middleware(LoadShedding)


# ---------------------------------------------------------------- cache helpers
def _seconds_left(row):
    return (datetime.fromisoformat(row['expires_at']) - datetime.now(timezone.utc)).total_seconds()


def _jitter(ttl):
    return ttl * random.uniform(0.9, 1.1)


def redis_get(key):
    if CACHE_MODE == 'none' or not redis_breaker.allow():
        if CACHE_MODE != 'none':
            inc('breaker_open_redis')
        return None
    try:
        raw = rds.get(key)
        redis_breaker.success()
        return None if raw is None else json.loads(raw)
    except redis.RedisError:
        inc('redis_errors')
        redis_breaker.failure()
        return None


def redis_set(key, value, ttl_s):
    if CACHE_MODE == 'none' or ttl_s < 1 or not redis_breaker.allow():
        return
    raw = json.dumps(value)
    if len(raw) > REDIS_MAX_BYTES:
        return                                     # big values slow Redis down (SIS 1): keep them out
    try:
        rds.set(key, raw, ex=int(ttl_s))
        redis_breaker.success()
    except redis.RedisError:
        inc('redis_errors')
        redis_breaker.failure()


def cache_store(snippet_id, row):
    if row is None:
        if CACHE_MODE == 'l1+redis':
            l1.set(snippet_id, NOT_FOUND, NEGATIVE_TTL_S)
        redis_set('s:' + snippet_id, NOT_FOUND, NEGATIVE_TTL_S)
        return
    left = _seconds_left(row)
    if CACHE_MODE == 'l1+redis':
        l1.set(snippet_id, row, min(left, _jitter(L1_TTL_CAP_S)))
    redis_set('s:' + snippet_id, row, min(left, _jitter(REDIS_TTL_CAP_S)))


# ---------------------------------------------------------------- single flight
_flights = {}
_flights_lock = threading.Lock()


class _Flight:
    def __init__(self):
        self.done, self.result, self.error = threading.Event(), None, None


def db_read(snippet_id):
    if not db_breaker.allow():
        inc('breaker_open_db')
        inc('shed_503')
        inc('shed_db_breaker')
        raise HTTPException(503, 'database unavailable')
    try:
        with pool.connection(timeout=POOL_WAIT_S) as conn:
            if SIMULATED_DB_DELAY_MS:
                time.sleep(SIMULATED_DB_DELAY_MS / 1000)
            row = conn.execute(
                '''SELECT id, content, title, language, created_at, expires_at FROM snippets
                   WHERE id = %s AND expires_at > now()''', (snippet_id,)).fetchone()
        db_breaker.success()
        inc('db_reads')
    except PoolTimeout:
        inc('shed_503')                             # bulkhead full: fail fast instead of queueing
        inc('shed_pool')
        raise HTTPException(503, 'database busy')
    except psycopg.Error:
        inc('db_errors')
        inc('db_unavailable')
        db_breaker.failure()
        raise HTTPException(503, 'database error')
    if row is None:
        return None
    return {'id': row[0], 'content': row[1], 'title': row[2], 'language': row[3],
            'created_at': row[4].isoformat(), 'expires_at': row[5].isoformat()}


def load_snippet(snippet_id):
    """Cache-aside read: L1 -> Redis -> DB (one request per key per pod)."""
    if CACHE_MODE == 'l1+redis':
        value = l1.get(snippet_id)
        if value is not None:
            inc('l1_hits')
            return None if value is NOT_FOUND or value.get('__not_found__') else value
    value = redis_get('s:' + snippet_id)
    if value is not None:
        inc('redis_hits')
        if value.get('__not_found__'):
            if CACHE_MODE == 'l1+redis':
                l1.set(snippet_id, NOT_FOUND, NEGATIVE_TTL_S)
            return None
        if CACHE_MODE == 'l1+redis':
            l1.set(snippet_id, value, min(_seconds_left(value), _jitter(L1_TTL_CAP_S)))
        return value

    if CACHE_MODE == 'none':
        return db_read(snippet_id)
    if not SINGLE_FLIGHT:
        row = db_read(snippet_id)
        cache_store(snippet_id, row)
        return row
    with _flights_lock:
        flight = _flights.get(snippet_id)
        leader = flight is None
        if leader:
            flight = _flights[snippet_id] = _Flight()
    if not leader:
        inc('coalesced')
        if not flight.done.wait(timeout=0.140):
            return db_read(snippet_id)              # leader is too slow: do not turn it into a 404
        if flight.error:
            raise flight.error
        return flight.result
    try:
        flight.result = db_read(snippet_id)
        cache_store(snippet_id, flight.result)
        return flight.result
    except HTTPException as error:
        flight.error = error
        raise
    finally:
        flight.done.set()
        with _flights_lock:
            _flights.pop(snippet_id, None)


def publish_view(snippet_id):
    # Fire-and-forget: a view statistic must never fail the read. Not only BufferError (local queue full)
    # can come out of produce(): while a restarted broker recreates the topic it raises KafkaException.
    # The first SIS 4 run caught only BufferError and returned 500 for ~0.7 % of reads right then.
    try:
        producer.produce('snippet-views', key=snippet_id, value=snippet_id, on_delivery=_kafka_delivery)
    except Exception:
        inc('kafka_dropped')
        inc('kafka_produce_errors')


# ---------------------------------------------------------------- endpoints
class CreateBody(BaseModel):
    content: str
    title: str = ''
    language: str = 'plaintext'
    ttl_seconds: int = DEFAULT_TTL


@app.get('/v1/snippets/{snippet_id}')
def get_snippet(snippet_id: str):
    inc('requests')
    row = load_snippet(snippet_id)
    if row is None:
        inc('not_found')
        raise HTTPException(404, 'snippet not found or expired')
    publish_view(snippet_id)
    return row


@app.get('/s/{snippet_id}', response_class=PlainTextResponse)
def get_public(snippet_id: str):
    return get_snippet(snippet_id)['content']


@app.post('/v1/snippets', status_code=201)
def create_snippet(body: CreateBody, idempotency_key: str | None = Header(default=None)):
    inc('requests')
    size = len(body.content.encode())
    if size > MAX_BYTES:
        raise HTTPException(413, 'content exceeds 1 MiB')
    if size < 1 or not MIN_TTL <= body.ttl_seconds <= MAX_TTL:
        raise HTTPException(422, 'invalid content or ttl_seconds')
    key = str(uuid.UUID(idempotency_key)) if idempotency_key else str(uuid.uuid4())
    if not db_breaker.allow():
        raise HTTPException(503, 'database unavailable')
    expires = datetime.now(timezone.utc) + timedelta(seconds=body.ttl_seconds)
    snippet_id = ''.join(secrets.choice(ALPHABET) for _ in range(8))
    response = {'id': snippet_id, 'url': f'/s/{snippet_id}', 'expires_at': expires.isoformat()}
    try:
        with pool.connection(timeout=0.5) as conn, conn.transaction():
            conn.execute('SET LOCAL statement_timeout = 1000')
            old = conn.execute('SELECT response FROM idempotency_keys WHERE key = %s', (key,)).fetchone()
            if old:
                return old[0]
            conn.execute('''INSERT INTO snippets (id, content, title, language, size_bytes, expires_at)
                            VALUES (%s, %s, %s, %s, %s, %s)''',
                         (snippet_id, body.content, body.title, body.language, size, expires))
            conn.execute('INSERT INTO idempotency_keys (key, response) VALUES (%s, %s)', (key, Jsonb(response)))
        db_breaker.success()
    except PoolTimeout:
        inc('shed_503')
        raise HTTPException(503, 'database busy')
    except psycopg.Error:
        db_breaker.failure()
        raise HTTPException(503, 'database error')
    inc('creates')
    return response


@app.get('/healthz')
def healthz():
    return {'ok': True}                             # liveness: the process answers, nothing else


@app.get('/ready')
def ready():
    return {'ok': True, 'pod': POD}                 # readiness does not depend on Redis or Kafka


@app.get('/metrics')
def metrics():
    with _metrics_lock:
        data = dict(METRICS)
    data.update(pod=POD, cache_mode=CACHE_MODE, single_flight=SINGLE_FLIGHT, redis_breaker=redis_breaker.state,
                db_breaker=db_breaker.state, in_flight=_in_flight, kafka_queue=len(producer))
    return data


@app.post('/admin/l1-clear')
def l1_clear():
    l1.clear()
    return {'ok': True, 'pod': POD}
