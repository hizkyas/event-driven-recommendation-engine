from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "user-clicks"
    kafka_group_id: str = "ranking-group"
    
    # Redis
    redis_url: str = "redis://localhost:6379/0"
    
    # Database
    database_url: str = "postgresql+asyncpg://postgres:password@localhost:5432/trending_db"
    
    # API
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    
    # Worker Settings
    flush_interval_seconds: float = 5.0
    flush_threshold_clicks: int = 50
    db_sync_interval_seconds: float = 30.0

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

settings = Settings()
