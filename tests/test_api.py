import pytest
from httpx import AsyncClient
from unittest.mock import AsyncMock

from src.api.main import app
from src.api.dependencies import get_kafka_producer

@pytest.fixture
def mock_producer():
    producer = AsyncMock()
    producer.send_and_wait = AsyncMock()
    return producer

@pytest.fixture
def override_get_kafka_producer(mock_producer):
    app.dependency_overrides[get_kafka_producer] = lambda: mock_producer
    yield
    app.dependency_overrides.clear()

@pytest.mark.asyncio
async def test_health_check_endpoint():
    async with AsyncClient(app=app, base_url="http://test") as ac:
        response = await ac.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "api"}

@pytest.mark.asyncio
async def test_register_click_success(override_get_kafka_producer, mock_producer):
    payload = {
        "user_id": "u123",
        "item_id": "item456",
        "timestamp": 1695420000
    }
    async with AsyncClient(app=app, base_url="http://test") as ac:
        response = await ac.post("/api/v1/clicks", json=payload)
    
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "success"
    assert data["item_id"] == "item456"
    
    # Verify mock was called
    mock_producer.send_and_wait.assert_called_once()
