ole: Real-Time Distributed Event Processor & Recommendation Engine
Status: MVP / Spec-Driven Development (SDD) Phase

1. Vision & Goal
Build a "Google-scale" demonstration project that handles real-time user clickstream data. The system must decouple Ingestion (FastAPI) from Processing (Kafka Workers) and use a Hot Cache (Redis) to serve sub-10ms search rankings.

2. Technical Stack
Backend: Python 3.10+ (FastAPI)

Message Broker: Apache Kafka (Confluent Platform)

In-Memory Store: Redis 7.0 (Vector search ready)

Infrastructure: Docker Compose (Orchestration)

CI/CD: GitHub Actions (Linting + Pytest)

Environment: Windows (PowerShell) / Linux (Docker)

3. System Architecture
Plaintext
[User Client] -> [FastAPI Producer] -> (Kafka Topic: user-clicks)
                                               |
                                     [Python Worker Consumer]
                                               |
          [Redis Cache] <--- (Update Rankings) --+--> [PostgreSQL (Future)]
4. Key Components & Files
docker-compose.yml: Defines Kafka, Zookeeper, and Redis containers.

producer.py: FastAPI server that accepts UserClick schemas and pushes to Kafka.

worker.py: (In-Progress) Consumer that performs ranking logic.

.github/workflows/ci-cd.yml: Automates quality gates.

5. Development Rules for Claude
Instruction to AI: Please follow these rules strictly when modifying this codebase.

Async First: Always use asyncio and aiokafka to prevent blocking the event loop.

Schema Enforcement: All data models must use Pydantic v2.

PowerShell Compatibility: When providing CLI commands, prioritize PowerShell syntax (e.g., use Test-NetConnection instead of telnet).

No Monoliths: Keep the Producer and Consumer logic in separate files to simulate microservices.

Logging: Log all Kafka events to stderr to avoid corrupting potential stdio-based streams.

6. Current Task: The Ranking Worker (worker.py)
Objective: Create a consumer that:

Listens to the user-clicks topic.

Maintains a local count of clicks per item_id.

Periodically (or every N clicks) updates Redis with the "Trending Items" list.

Handles "Graceful Shutdown" so Kafka offsets are committed properly.