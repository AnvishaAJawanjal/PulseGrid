# PulseGrid

**Local fleet telemetry and operations intelligence**

Follow ten simulated vehicles on an offline map, inspect speed and fuel
readings, and investigate unusual observations. The local demo combines
threshold rules with a small Gaussian model. All measurements are synthetic.

## Run the demo on Windows

Run PowerShell in the project root. Use Python 3.12 and Ubuntu WSL2 with
Docker Compose. For a fresh checkout run `py -3.12 -m venv venv` first.
The following also upgrades an existing Phase 4 environment.

```powershell
.\venv\Scripts\python.exe -m pip install -r requirements.txt
if (!(Test-Path .env)) { .\venv\Scripts\python.exe -m pulsegrid.init_env }
wsl.exe -d Ubuntu -- docker compose up -d --wait --wait-timeout 120
.\venv\Scripts\python.exe -m pulsegrid.init_reader
.\venv\Scripts\python.exe -m pulsegrid.api
```

Leave the API running. Open two more PowerShell tabs in the project root.

| Tab | Command |
| --- | --- |
| Dashboard | `.\venv\Scripts\python.exe -m streamlit run dashboard.py --server.address 127.0.0.1` |
| Five-minute drive | `.\venv\Scripts\python.exe -m pulsegrid.demo` |

Open [the dashboard](http://127.0.0.1:8501) and [Swagger UI](http://127.0.0.1:8000/docs).
Allow a few seconds for the first update. The default drive sends 150
batches of ten events, two seconds apart. The dashboard refreshes every
five seconds and shows UTC. After 20 seconds without a fresh selected
reading, it flags the data as historical. Run the drive again for a new
session once the previous drive has finished. Stop the processes with Ctrl+C
and run `wsl.exe -d Ubuntu -- docker compose down` to preserve both volumes.

## How it works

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
event and scores new observations with threshold rules and a Gaussian model.
It commits telemetry and findings together before acknowledging Kafka offsets.
FastAPI reads persisted state; Streamlit uses the API rather than querying the
database directly. See [docs/architecture.md](docs/architecture.md) for the
full MVP design and event contract.

## Local stack

- Windows Python 3.12 runs the simulator, processor, FastAPI and Streamlit.
- Docker Compose runs one Apache Kafka 4.1.2 KRaft broker and PostgreSQL 17.9.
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

Integration tests require explicit opt-in. See the [isolated QA procedure and results](docs/verification.md).

## Guides

- [Setup, API examples and shutdown](docs/local-development.md)
- [Live product walkthrough and pilot proposal](docs/product.md)
- [Event contract and processing design](docs/architecture.md)

## Deployment and validation limits

- Keep services on loopback. This demo lacks customer authentication,
  tenant isolation and transport encryption. Keep `.env` local and avoid
  sharing resolved Compose configuration or container environment dumps.
- Run one writer at a time. The drive includes its own processor. Kafka
  has a single replica and PostgreSQL has no automatic history pruning.
  Monitor disk usage and preserve both volumes together.
- All routes, telemetry and injected faults are synthetic. The map uses
  a simulated circuit. Model scores describe one synthetic holdout.
- The one-minute QA workload and sampled container memory do not establish
  sustained capacity, total laptop memory usage or high availability.
  See the [deployment gates](docs/product.md#proposed-customer-deployment-gates)
  before planning a customer pilot.
