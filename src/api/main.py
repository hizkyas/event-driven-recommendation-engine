import json
import logging
from contextlib import asynccontextmanager
from typing import Dict, Any

from fastapi import FastAPI, HTTPException, Depends
from aiokafka import AIOKafkaProducer
from tenacity import retry, stop_after_attempt, wait_exponential

from src.config import settings
from src.api.models import UserClick, ClickResponse
from src.api.dependencies import get_kafka_producer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, min=2, max=10))
async def connect_kafka() -> AIOKafkaProducer:
    logger.info("Attempting to connect to Kafka...")
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    await producer.start()
    logger.info("Connected to Kafka producer successfully.")
    return producer

@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        producer = await connect_kafka()
        app.state.producer = producer
        yield
    except Exception as e:
        logger.error(f"Failed to start Kafka producer: {e}")
        raise
    finally:
        if hasattr(app.state, "producer"):
            await app.state.producer.stop()

app = FastAPI(
    title="Event Ingestion API",
    description="API for ingesting real-time user clickstream data.",
    version="1.0.0",
    lifespan=lifespan
)

@app.get("/health", summary="Health Check")
async def health_check() -> Dict[str, str]:
    return {"status": "ok", "service": "api"}

@app.post("/api/v1/clicks", response_model=ClickResponse, summary="Register a user click")
async def register_click(
    click: UserClick,
    producer: AIOKafkaProducer = Depends(get_kafka_producer)
) -> Dict[str, Any]:
    try:
        if not producer:
            raise HTTPException(status_code=500, detail="Producer not initialized")
        
        await producer.send_and_wait(settings.kafka_topic, click.model_dump())
        return {"status": "success", "message": "Click registered", "item_id": click.item_id}
    except Exception as e:
        logger.error(f"Error producing message: {e}")
        raise HTTPException(status_code=500, detail="Internal Server Error")
