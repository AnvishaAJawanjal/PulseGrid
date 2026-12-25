# PulseGrid

**Real-Time Fleet & Operations Intelligence Platform**

PulseGrid is a planned portfolio project for ingesting simulated vehicle
telemetry, detecting operational anomalies, and presenting live fleet
analytics. It is designed to run locally with a small Docker Compose setup.

## Current status

This repository currently contains the Phase 1 architecture and development
guidance only. It does not yet include application code, a telemetry
simulator, Docker Compose services, or a runnable environment. No dependencies
or containers have been installed or started.

## MVP at a glance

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

Contributor instructions, validation expectations, and the planned test
command are in [AGENTS.md](AGENTS.md). When the Python application is
implemented, the intended test command is:

```text
python -m pytest
```

There is no runnable setup or test command yet because Phase 1 is
documentation-only.
