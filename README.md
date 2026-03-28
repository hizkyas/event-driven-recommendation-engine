# Event-Driven Recommendation Engine

A "Google-scale" demonstration project handling real-time user clickstream data. The pipeline securely separates data ingestion, processing, and long-term storage across diverse modern architectures.

## Architecture & Stack
- **Ingestion API**: FastAPI (Python 3.10) with Pydantic v2 schemas serving fully async telemetry tracks.
- **Message Broker**: Confluent Kafka tracking distributed pub/subs across `user-clicks`.
- **Stream Processing**: Async aiokafka Consumer with built-in retry-logic (Tenacity).
- **Hot Cache**: Redis (`redis.asyncio`) maintaining real-time event leaderboards utilizing `ZINCRBY`.
- **Durable Storage**: PostgreSQL async schemas persisting the Redis leaderboards via `INSERT ... ON CONFLICT DO UPDATE`.
- **Containerization**: 100% Docker-Compose orchestrated infrastructure. 

## Running Locally

Simply stand up the entire cluster:
```bash
docker-compose up --build
```
*Note: Due to our tenacity exponential back-off implementations, the API and Python workers will intelligently wait until Kafka and Postgres finish spinning up before establishing their data links!*

## Testing End-to-End
Once everything connects, blast some events to the pipeline:
```bash
curl -X POST http://localhost:8000/api/v1/clicks \
-H "Content-Type: application/json" \
-d '{"user_id":"demo1","item_id":"123","timestamp":100}'
```

The system automatically writes to Kafka, the async Worker intercepts the message, updates the local rankings, and asynchronously syncs back to Redis and Postgres.
