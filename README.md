# ⚡ WALFlow – PostgreSQL Change Data Capture Engine

> A lightweight, asynchronous PostgreSQL Change Data Capture (CDC) engine that reads database changes directly from the **Write-Ahead Log (WAL)** using logical replication and delivers them as ordered, deduplicable event streams to downstream systems.

![Python](https://img.shields.io/badge/Python-3.12-blue)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Logical_Replication-336791)
![Redis](https://img.shields.io/badge/Redis-Streams-red)
![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED)
![Prometheus](https://img.shields.io/badge/Prometheus-Monitoring-E6522C)
![Grafana](https://img.shields.io/badge/Grafana-Dashboard-F46800)
![License](https://img.shields.io/badge/License-MIT-green)

---

# 📌 Overview

WALFlow is a PostgreSQL Change Data Capture engine designed to capture database changes in real time without relying on application-level triggers or polling.

It uses PostgreSQL **logical replication** to read committed database changes from the Write-Ahead Log (WAL), decodes them using a custom `pgoutput` protocol decoder, and processes them through an asynchronous event-processing pipeline.

The engine delivers change events to multiple downstream sinks, including Redis Streams, webhooks, and files.

WALFlow also incorporates checkpointing, retries, dead-letter queues, backpressure handling, schema evolution support, and monitoring to improve reliability and operational visibility.

Think of it as a small, readable Debezium-style CDC engine built with Python.

---

# ✨ Features

- ⚡ Real-time PostgreSQL change data capture using logical replication
- 🔍 Custom `pgoutput` protocol decoder
- 🔄 INSERT, UPDATE, DELETE and TRUNCATE event processing
- 📦 Asynchronous event-processing pipeline
- 🚀 Redis Streams, Webhook and File sinks
- 🔐 Configurable column masking and data transformation
- 📍 Checkpointing and recovery after interruptions
- 🔁 Automatic retries with exponential backoff and jitter
- 🛡️ Per-sink circuit breakers and dead-letter queues
- ⚖️ Bounded queues and backpressure handling
- 🔀 Per-row-key event ordering with parallel processing
- 📸 Consistent initial snapshot support
- 🧬 Schema evolution tracking and versioning
- 📊 Prometheus metrics and Grafana dashboards
- 🌐 FastAPI-based health, readiness and administration endpoints
- 🐳 Docker Compose-based deployment

---

# 🛠️ Tech Stack

| Technology | Purpose |
|---|---|
| Python | Core programming language |
| PostgreSQL | Source database |
| Logical Replication / WAL | Change data capture |
| pgoutput | Logical replication protocol |
| Redis Streams | Event streaming and checkpoint storage |
| FastAPI | Admin API |
| asyncio | Asynchronous event processing |
| Docker | Containerization |
| Prometheus | Metrics collection |
| Grafana | Monitoring and visualization |
| Pydantic | Configuration validation |
| Pytest | Automated testing |
| Ruff / MyPy | Code quality and static type checking |

---

# 🏗️ System Architecture

WALFlow follows a modular architecture that separates database change capture, event decoding, transformation, processing and delivery.

```text
             PostgreSQL Database
                      |
                      ▼
              Write-Ahead Log
                      |
                      ▼
              Logical Replication
                      |
                      ▼
                WAL Reader
                      |
                      ▼
              pgoutput Decoder
                      |
                      ▼
                Transformers
              (Filter / Mask)
                      |
                      ▼
             Partition Dispatcher
                      |
             ┌────────┼────────┐
             ▼        ▼        ▼
          Worker   Worker   Worker
             |        |        |
             ▼        ▼        ▼
          Redis    Webhook    File
          Streams
             |
             ▼
       Downstream Consumers

       Checkpoint & Acknowledgement
       Monitoring & Admin API
```

---

# 🔄 Event Processing Workflow

1. **WAL Reading:** Connects to PostgreSQL through logical replication and reads committed changes from the WAL.
2. **Decoding:** The custom `pgoutput` decoder converts replication messages into structured database events.
3. **Transformation:** Events pass through configurable transformers for filtering, masking and column removal.
4. **Partitioning:** Events are distributed into hash-based partitions to preserve per-row-key ordering.
5. **Asynchronous Delivery:** Workers deliver events to configured sinks with retry and failure-handling mechanisms.
6. **Acknowledgement:** The acknowledgement tracker advances the replication position only after the required sink acknowledgements or configured DLQ handling.
7. **Checkpointing:** Progress is checkpointed to support recovery after interruptions.

---

# 📂 Project Structure

```text
walflow/
│
├── src/
│   └── walflow/
│       ├── api/             # FastAPI administration endpoints
│       ├── checkpoint/      # Checkpoint storage
│       ├── core/            # Events, interfaces and LSN utilities
│       ├── dlq/             # Dead-letter queue
│       ├── observability/   # Metrics and logging
│       ├── pipeline/        # Dispatcher, acknowledgement and processing
│       ├── sinks/           # Redis, webhook and file sinks
│       └── source/          # WAL reader, decoder and snapshot
│
├── config/                  # Example configuration
├── deploy/                  # Docker, PostgreSQL and monitoring setup
├── docs/                    # Architecture and technical documentation
├── examples/                # FinOps demo and webhook receiver
├── benchmarks/              # Performance benchmarks
├── scripts/                 # Local infrastructure scripts
├── tests/
│   ├── unit/
│   ├── integration/
│   └── chaos/
│
├── .github/workflows/       # GitHub Actions CI
├── pyproject.toml
├── Makefile
├── Dockerfile
├── CHANGELOG.md
└── README.md
```

---

# 🚀 Getting Started

## Prerequisites

- Docker
- Docker Compose
- Git

## Clone Repository

```bash
git clone https://github.com/Ishwari345/walflow.git
cd walflow
```

## Start WALFlow

```bash
docker compose -f deploy/compose.yml --profile demo up --build
```

This starts the PostgreSQL database, Redis, WALFlow engine, Prometheus, Grafana and demo services.

## Access Services

| Service | URL |
|---|---|
| WALFlow API | http://localhost:8080 |
| API Documentation | http://localhost:8080/docs |
| Health Endpoint | http://localhost:8080/health |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |

## Generate Database Changes

Run an UPDATE operation:

```bash
docker compose -f deploy/compose.yml exec postgres \
  psql -U postgres app \
  -c "UPDATE customers SET plan='enterprise' WHERE id=2"
```

Inspect the resulting event in Redis Streams:

```bash
docker compose -f deploy/compose.yml exec redis \
  redis-cli XREVRANGE walflow.public.customers + - COUNT 5
```

You can observe the captured database changes in the Redis event stream.

---

# 📊 Monitoring & Observability

WALFlow integrates Prometheus and Grafana to provide operational visibility into the CDC pipeline.

Monitoring includes:

- Replication lag
- WAL retention
- Event throughput
- Processing latency
- Queue depth
- Delivery failures
- Retries and dead-letter queue metrics

Grafana provides dashboards for monitoring the engine and its processing pipeline.

---

# 🛡️ Reliability & Delivery Guarantees

WALFlow uses an **at-least-once delivery model** with deterministic event identifiers.

Key mechanisms include:

- Checkpoint-based recovery
- Transaction-aware acknowledgement tracking
- Per-row-key ordering
- Redis sink deduplication
- Retry with exponential backoff
- Circuit breakers
- Dead-letter queue and replay
- Bounded queues for backpressure management

The engine has also been tested with process interruption and recovery scenarios, including changes made while the engine was offline.

**Note:** Delivery guarantees depend on the configured sinks, checkpoint state, PostgreSQL WAL retention and operational assumptions. At-least-once delivery can involve duplicate events; downstream consumers should use event IDs for idempotency.

---

# 🧪 Testing

WALFlow includes unit, integration and chaos test suites.

Testing covers:

- Custom `pgoutput` protocol decoding
- Event acknowledgement and ordering
- Configuration validation
- Sink delivery and failure handling
- Checkpoint and DLQ behavior
- PostgreSQL integration
- Snapshot and schema-related scenarios
- Crash recovery

Run the test suite:

```bash
pytest
```

Run code quality checks:

```bash
ruff check .
mypy src
```

---

# ⚡ Performance

WALFlow includes a benchmark suite for evaluating event-processing throughput and delivery latency.

| Scenario | Measured Result |
|---|---:|
| Backlog drain – Null sink, 100-row transactions | ~54,000 events/sec |
| Backlog drain – Null sink, 1-row transactions | ~33,000 events/sec |
| Backlog drain – Redis Streams sink | ~15,800 events/sec |
| Steady 200 commits/sec – p50 latency | 0.5 ms |
| Steady 200 commits/sec – p95 latency | 0.7 ms |
| Steady 200 commits/sec – p99 latency | 1.2 ms |

*Measurements are from a shared single-vCPU environment with PostgreSQL, Redis and WALFlow running on the same machine. These are benchmark results, not production performance guarantees.*

Reproduce benchmarks:

```bash
python benchmarks/bench.py
```

---

# ⚠️ Current Limitations

- One active consumer per replication slot; no built-in leader election.
- Single-process architecture.
- Interrupted initial snapshots restart from the beginning.
- No arbitrary historical replay from an acknowledged LSN.
- DDL changes are reflected through schema tracking rather than emitted as separate DDL events.
- PostgreSQL logical replication captures supported row-level changes, not sequences or large objects.
- PostgreSQL failover requires additional handling of logical replication slots.

---

# 🎯 Applications

- Real-time database synchronization
- Cache and search-index updates
- Event-driven application architectures
- Data pipeline integration
- Database change monitoring
- Audit and downstream event processing
- Microservice data synchronization

---

# 🔮 Future Enhancements

- High availability and leader election
- Distributed processing
- Historical event replay
- Resumable snapshots
- Additional event sinks
- Enhanced deployment and orchestration support

---

# 📚 Documentation

For a deeper understanding of WALFlow, explore:

- [Architecture](docs/ARCHITECTURE.md)
- [Delivery Guarantees](docs/DELIVERY_GUARANTEES.md)
- [Design Decisions](docs/DESIGN_DECISIONS.md)
- [Deployment Guide](docs/DEPLOYMENT.md)
- [Operations Guide](docs/OPERATIONS.md)
- [Testing Guide](docs/TESTING.md)
- [Benchmark Details](docs/BENCHMARKS.md)
- [Interview Guide](docs/INTERVIEW_GUIDE.md)

---

# 👨‍💻 Author

**Ishwari Bagewadi**

Information Science Engineering Student

---

# 📜 License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.

---

⭐ If you find WALFlow interesting, consider giving the repository a star!
