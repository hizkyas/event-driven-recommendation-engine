import pytest
from unittest.mock import Mock, AsyncMock

from src.worker.processor import ClickProcessor

@pytest.fixture
def mock_redis():
    redis = AsyncMock()
    # Mocking redis.pipeline() context manager
    pipeline_mock = AsyncMock()
    pipeline_mock.__aenter__.return_value = pipeline_mock
    pipeline_mock.zincrby = Mock()
    pipeline_mock.execute = AsyncMock()
    redis.pipeline.return_value = pipeline_mock
    return redis

@pytest.fixture
def mock_kafka():
    kafka = AsyncMock()
    return kafka

@pytest.mark.asyncio
async def test_flush_to_redis_empty(mock_kafka, mock_redis):
    processor = ClickProcessor(mock_kafka, mock_redis)
    await processor.flush_to_redis()
    # Pipeline should not be called if empty
    mock_redis.pipeline.assert_not_called()

@pytest.mark.asyncio
async def test_flush_to_redis_with_data(mock_kafka, mock_redis):
    processor = ClickProcessor(mock_kafka, mock_redis)
    processor.click_counts = {"item_1": 5, "item_2": 3}
    
    await processor.flush_to_redis()
    
    # Assert buffer was cleared
    assert len(processor.click_counts) == 0  
    
    pipeline_mock = mock_redis.pipeline.return_value.__aenter__.return_value
    assert pipeline_mock.zincrby.call_count == 2
    pipeline_mock.execute.assert_called_once()

@pytest.mark.asyncio
async def test_initiate_shutdown(mock_kafka, mock_redis):
    processor = ClickProcessor(mock_kafka, mock_redis)
    assert not processor.shutdown_event.is_set()
    processor.initiate_shutdown()
    assert processor.shutdown_event.is_set()
