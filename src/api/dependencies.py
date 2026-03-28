import logging
from fastapi import Request
from aiokafka import AIOKafkaProducer

logger = logging.getLogger(__name__)

async def get_kafka_producer(request: Request) -> AIOKafkaProducer:
    """Dependency to get the Kafka producer from app state."""
    return request.app.state.producer
