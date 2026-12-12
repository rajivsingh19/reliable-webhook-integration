# Shipment Webhook Demo

A local portfolio demo with a FastAPI webhook receiver, a Celery worker, and Redis. The dashboard sends a fictional shipment event, simulates a temporary failure, and can redeliver an event to show that it records the shipment only once.

## Run locally

1. Start a dedicated Redis instance. With Docker, run `docker run --rm --name webhook-demo-redis -p 127.0.0.1:6379:6379 redis:7-alpine`.
2. Install the Python dependencies with `python -m pip install -r requirements.txt` in a virtual environment.
3. Run `python -m celery -A app.worker worker --pool=solo --loglevel=info` in a terminal in this directory.
4. Run `python -m uvicorn app:app` in another terminal. Open `http://127.0.0.1:8000` for the dashboard or `/docs` for the API reference.

Set `WEBHOOK_REDIS_URL` in both terminals to change the Redis host or port. Provide it without a database path. State uses database 0 and the task broker uses database 1.

To use the signed endpoint, set `WEBHOOK_DEMO_SECRET` in the API terminal. POST JSON such as `{"event_id":"evt-100","shipment":"SHP-100"}` to `/api/webhooks/shipments`. Set `X-Webhook-Timestamp` to the current Unix timestamp. Set `X-Webhook-Signature` to the hex HMAC-SHA256 of the timestamp, a period, and the exact request body, in that order. Resend the same event ID on delivery retries.

The simulated shipment record and the processed state are written together in Redis. An event ID cannot be reused for a different shipment. Fixture routes are intended for local use. The shipment receiver does not contact a carrier or other external service.
