import asyncio
import json
import logging
from typing import Dict
from aiokafka import AIOKafkaConsumer
from redis.asyncio import Redis
from sqlalchemy.dialects.postgresql import insert

from src.config import settings
from src.db.session import async_session
from src.db.models import TrendingItem

logger = logging.getLogger(__name__)

class ClickProcessor:
    def __init__(self, consumer: AIOKafkaConsumer, redis_client: Redis):
        self.consumer = consumer
        self.redis_client = redis_client
        self.click_counts: Dict[str, int] = {}
        self.shutdown_event = asyncio.Event()

    async def flush_to_redis(self) -> None:
        if not self.click_counts:
            return
        
        logger.info(f"Flushing {len(self.click_counts)} items to Redis")
        
        current_counts = self.click_counts
        self.click_counts = {}
        
        try:
            async with self.redis_client.pipeline(transaction=True) as pipe:
                for item_id, count in current_counts.items():
                    pipe.zincrby("trending_items", count, item_id)
                await pipe.execute()
            logger.info("Successfully flushed to Redis.")
        except Exception as e:
            logger.error(f"Error flushing to Redis: {e}")
            for item_id, count in current_counts.items():
                self.click_counts[item_id] = self.click_counts.get(item_id, 0) + count

    async def sync_to_postgres(self) -> None:
        """Pulls the entire ranking from Redis and upserts into PostgreSQL."""
        try:
            # Fetch all items with their scores from the sorted set
            trending_data = await self.redis_client.zrange("trending_items", 0, -1, withscores=True)
            if not trending_data:
                return
                
            logger.info(f"Syncing {len(trending_data)} item rankings from Redis to PostgreSQL...")
            
            # Prepare values for bulk upsert
            values = [{"item_id": item_id, "total_clicks": int(score)} for item_id, score in trending_data]

            async with async_session() as session:
                async with session.begin():
                    stmt = insert(TrendingItem).values(values)
                    # ON CONFLICT DO UPDATE
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["item_id"],
                        set_={"total_clicks": stmt.excluded.total_clicks}
                    )
                    await session.execute(stmt)
                    
            logger.info("PostgreSQL sync successful.")
        except Exception as e:
            logger.error(f"Error syncing to PostgreSQL: {e}")

    async def flusher_task(self) -> None:
        """Background task to flush data periodically to Redis."""
        while not self.shutdown_event.is_set():
            try:
                await asyncio.sleep(settings.flush_interval_seconds)
                await self.flush_to_redis()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Flusher task error: {e}")

    async def pg_sync_task(self) -> None:
        """Background task to sync from Redis to PostgreSQL."""
        while not self.shutdown_event.is_set():
            try:
                await asyncio.sleep(settings.db_sync_interval_seconds)
                await self.sync_to_postgres()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"PostgreSQL sync task error: {e}")

    async def consume_messages(self) -> None:
        """Main consumer loop."""
        total_consumed = 0
        try:
            async for msg in self.consumer:
                if self.shutdown_event.is_set():
                    break
                    
                try:
                    data = json.loads(msg.value.decode('utf-8'))
                    item_id = data.get('item_id')
                    if item_id:
                        self.click_counts[item_id] = self.click_counts.get(item_id, 0) + 1
                        total_consumed += 1
                        
                        if sum(self.click_counts.values()) >= settings.flush_threshold_clicks:
                             logger.info(f"Reached flush threshold ({settings.flush_threshold_clicks} clicks).")
                             await self.flush_to_redis()
                             
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    
        except asyncio.CancelledError:
            pass
        finally:
            logger.info(f"Consumer loop exiting after reading {total_consumed} messages")

    def initiate_shutdown(self) -> None:
        logger.info("Initiating graceful shutdown...")
        self.shutdown_event.set()
