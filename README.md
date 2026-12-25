# PulseGrid

**Real-Time Fleet & Operations Intelligence Platform**

PulseGrid is a portfolio project for ingesting simulated vehicle
telemetry, detecting operational anomalies, and presenting live fleet
analytics. It is designed to run locally with a small Docker Compose setup.

## Current status

Phase 2 implements a local Kafka broker, deterministic simulator and finite
verification consumer. Follow the [Windows setup and run guide](docs/local-development.md)
to produce and verify 1,000 events. The durable processor, database, API and
dashboard below are planned for later phases.

## Planned MVP at a glance

```text
Synthetic simulator
        |
        v
Kafka: telemetry.raw (keyed by vehicle_id)
        |
        v
Validate, deduplicate, and detect anomalies
        |
        v
PostgreSQL: telemetry + anomaly records
        |
        v
FastAPI read endpoints
        |
        v
Streamlit operations dashboard
```

The simulator publishes versioned JSON events. The processor validates each
event, stores it idempotently, and evaluates simple, documented anomaly rules.
FastAPI reads persisted state; Streamlit uses the API rather than querying the
database directly. See [docs/architecture.md](docs/architecture.md) for the
full MVP design and event contract.

## Planned local stack

- Python 3.12, FastAPI, and Streamlit
- One Apache Kafka broker in KRaft mode
- PostgreSQL
- Docker Compose
- Pytest

The local design favors one broker and modest defaults for a Windows 11,
WSL2, Docker Desktop laptop with 8 GB of RAM. Production deployment,
multi-broker resilience, real vehicle integrations, and authentication
providers are outside this MVP.

## Development and testing

See [AGENTS.md](AGENTS.md) for contributor guidance. From the project root
with the Python 3.12 environment active, run:

```text
python -m pytest
```

The Kafka integration test requires an explicit opt-in documented in the guide.
