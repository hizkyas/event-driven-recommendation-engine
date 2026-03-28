import asyncio
import logging
import signal
import sys
from aiokafka import AIOKafkaConsumer
from redis.asyncio import Redis
from tenacity import retry, stop_after_attempt, wait_exponential

from src.config import settings
from src.worker.processor import ClickProcessor
from src.db.session import init_db

logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("WorkerMain")

@retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, min=2, max=10))
async def connect_pg() -> None:
    logger.info("Attempting to connect to PostgreSQL and initialize tables...")
    await init_db()
    logger.info("PostgreSQL ready.")

@retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, min=2, max=10))
async def connect_kafka_consumer() -> AIOKafkaConsumer:
    logger.info("Attempting to connect to Kafka Consumer...")
    consumer = AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )
    await consumer.start()
    logger.info("Connected to Kafka consumer successfully.")
    return consumer

@retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, min=2, max=10))
async def connect_redis() -> Redis:
    logger.info(f"Attempting to connect to Redis at {settings.redis_url}...")
    client = Redis.from_url(settings.redis_url, decode_responses=True)
    await client.ping()
    logger.info("Connected to Redis successfully.")
    return client

async def main() -> None:
    redis_client = None
    consumer = None

    try:
        await connect_pg()
        redis_client = await connect_redis()
        consumer = await connect_kafka_consumer()
    except Exception as e:
        logger.error(f"Failed to initialize connections: {e}")
        if consumer:
            await consumer.stop()
        if redis_client:
            await redis_client.aclose() if hasattr(redis_client, 'aclose') else await redis_client.close()
        sys.exit(1)

    processor = ClickProcessor(consumer, redis_client)

    # Setup signal handlers
    if sys.platform != 'win32':
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, processor.initiate_shutdown)
    else:
        try:
            signal.signal(signal.SIGINT, lambda s, f: processor.initiate_shutdown())
            signal.signal(signal.SIGTERM, lambda s, f: processor.initiate_shutdown())
            signal.signal(signal.SIGBREAK, lambda s, f: processor.initiate_shutdown())
        except AttributeError:
            pass

    logger.info("Starting Ranking Worker processing loops...")
    
    flusher = asyncio.create_task(processor.flusher_task())
    pg_sync = asyncio.create_task(processor.pg_sync_task())
    
    try:
        consumer_task = asyncio.create_task(processor.consume_messages())
        
        await processor.shutdown_event.wait()
        
        flusher.cancel()
        pg_sync.cancel()
        consumer_task.cancel()
        
        logger.info("Performing final flush to Redis before shutdown...")
        await processor.flush_to_redis()
        
        logger.info("Performing final sync to PostgreSQL before shutdown...")
        await processor.sync_to_postgres()
        
        logger.info("Committing Kafka offsets...")
        await consumer.commit()
        
    except Exception as e:
        logger.error(f"Error in main loop: {e}")
    finally:
        logger.info("Closing connections...")
        await consumer.stop()
        if hasattr(redis_client, 'aclose'):
            await redis_client.aclose()
        else:
            await redis_client.close()
        logger.info("Worker shutdown complete.")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Worker stopped by KeyboardInterrupt.")
