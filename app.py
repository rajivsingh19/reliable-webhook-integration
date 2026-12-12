from hashlib import sha256
from hmac import compare_digest, new as hmac_new
import os
from pathlib import Path
import time
from uuid import uuid4

from celery import Celery
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from kombu.exceptions import OperationalError
from pydantic import BaseModel, Field, ValidationError
from redis import Redis

ROOT = Path(__file__).parent
REDIS_URL = os.environ.get('WEBHOOK_REDIS_URL', 'redis://127.0.0.1:6379')
STATE_PREFIX = 'webhook-demo:events:'
RECENT_KEY = 'webhook-demo:recent'
store = Redis.from_url(f'{REDIS_URL}/0', decode_responses=True, socket_timeout=3)
worker = Celery('webhook_demo', broker=f'{REDIS_URL}/1')
worker.conf.update(task_acks_late=True, worker_prefetch_multiplier=1, task_ignore_result=True, task_publish_retry=False)
app = FastAPI(title='Shipment Webhook Demo')

register = store.register_script('''
local old = redis.call('HGET', KEYS[1], 'payload')
if old then
  if old ~= ARGV[1] then return -1 end
  redis.call('HINCRBY', KEYS[1], 'duplicates', 1)
  return 0
end
redis.call('HSET', KEYS[1], 'payload', ARGV[1], 'shipment', ARGV[2],
  'simulate_failure', ARGV[3], 'status', 'queued', 'attempts', 0, 'effects', 0, 'duplicates', 0)
redis.call('ZADD', KEYS[2], ARGV[4], ARGV[5])
return 1
''')

apply_event = store.register_script('''
local status = redis.call('HGET', KEYS[1], 'status')
if not status or status == 'processed' then return 0 end
local now = tonumber(redis.call('TIME')[1])
if status == 'retrying' then
  local remaining = tonumber(redis.call('HGET', KEYS[1], 'retry_at')) - now
  if remaining > 0 then return remaining end
end
local attempt = redis.call('HINCRBY', KEYS[1], 'attempts', 1)
if attempt == 1 and redis.call('HGET', KEYS[1], 'simulate_failure') == '1' then
  redis.call('HSET', KEYS[1], 'status', 'retrying', 'retry_at', now + 4)
  return 4
end
-- The fictional shipment record and completion state share one atomic write.
redis.call('HSET', KEYS[1], 'status', 'processed', 'effects', 1,
  'shipment_record', redis.call('HGET', KEYS[1], 'shipment'))
return 0
''')


@worker.task(bind=True, max_retries=None)
def process_event(self, event_id: str):
    delay = apply_event(keys=[STATE_PREFIX + event_id])
    if delay:
        raise self.retry(countdown=delay)


class Shipment(BaseModel):
    event_id: str = Field(pattern=r'^[A-Za-z0-9_-]{1,64}$')
    shipment: str = Field(pattern=r'^[A-Z0-9-]{1,32}$')


def ingest(event: Shipment, simulate_failure: bool = False):
    key = STATE_PREFIX + event.event_id
    result = register(keys=[key, RECENT_KEY], args=[event.model_dump_json(), event.shipment,
        int(simulate_failure), time.time(), event.event_id])
    if result == -1:
        raise HTTPException(409, 'This event ID was already used for a different shipment.')
    if store.hget(key, 'status') != 'processed':
        try:
            process_event.delay(event.event_id)
        except OperationalError as exc:
            raise HTTPException(503, 'The queue is unavailable. Retry with the same event ID.') from exc
    return {'event_id': event.event_id, 'duplicate': result == 0}


@app.get('/', include_in_schema=False)
def dashboard():
    return FileResponse(ROOT / 'index.html')


@app.post('/api/webhooks/shipments', status_code=202)
async def receive_shipment(request: Request):
    secret = os.environ.get('WEBHOOK_DEMO_SECRET')
    if not secret:
        raise HTTPException(503, 'A webhook signing secret is required.')
    raw = bytearray()
    async for chunk in request.stream():
        raw.extend(chunk)
        if len(raw) > 8192:
            raise HTTPException(413, 'Webhook body exceeds 8 KB.')
    timestamp = request.headers.get('X-Webhook-Timestamp', '')
    signature = request.headers.get('X-Webhook-Signature', '')
    if not timestamp.isascii() or not timestamp.isdigit() or len(timestamp) > 12 or abs(time.time() - int(timestamp)) > 300:
        raise HTTPException(401, 'Invalid or expired signature.')
    expected = hmac_new(secret.encode(), timestamp.encode() + b'.' + raw, sha256).hexdigest()
    if not signature.isascii() or not compare_digest(signature, expected):
        raise HTTPException(401, 'Invalid or expired signature.')
    try:
        shipment = Shipment.model_validate_json(raw)
    except ValidationError as exc:
        raise HTTPException(422, 'Provide a valid event ID and shipment reference.') from exc
    return ingest(shipment)


@app.post('/api/demo/events', status_code=202)
def send_fixture(retry: bool = False):
    fixture_id = uuid4().hex[:10]
    return ingest(Shipment(event_id=f'demo-{fixture_id}', shipment=f'SHP-{fixture_id[:5].upper()}'), retry)


@app.post('/api/demo/events/{event_id}/redeliver', status_code=202)
def redeliver_fixture(event_id: str):
    payload = store.hget(STATE_PREFIX + event_id, 'payload') if event_id.startswith('demo-') else None
    if not payload:
        raise HTTPException(404, 'Demo event not found.')
    return ingest(Shipment.model_validate_json(payload))


@app.get('/api/demo/events')
def recent_events():
    event_ids = store.zrevrange(RECENT_KEY, 0, 49)
    with store.pipeline(transaction=False) as pipeline:
        for event_id in event_ids:
            pipeline.hgetall(STATE_PREFIX + event_id)
        return [dict(event_id=event_id, **{key: values[key] for key in ('shipment', 'status', 'attempts', 'effects', 'duplicates')})
                for event_id, values in zip(event_ids, pipeline.execute()) if values]
