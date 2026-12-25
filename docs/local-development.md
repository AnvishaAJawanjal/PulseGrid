# Local Kafka, PostgreSQL, FastAPI and Streamlit

Use Windows PowerShell in C:\Users\anvis\PulseGrid. Prerequisites are
Windows Python 3.12 with the py launcher, Ubuntu on WSL2 with access to the
project drive, and a running local Docker engine with Compose in Ubuntu.
These commands use Windows Python and Ubuntu Docker. If Docker is available
natively, omit the `wsl.exe -d Ubuntu --` prefix. Use a local Docker context.

## Setup

```powershell
py -3.12 -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt
.\venv\Scripts\python.exe -m pip check
if (!(Test-Path .env)) { .\venv\Scripts\python.exe -m pulsegrid.init_env }
wsl.exe -d Ubuntu -- docker compose config -q
wsl.exe -d Ubuntu -- docker compose pull
wsl.exe -d Ubuntu -- docker compose up -d --wait --wait-timeout 120
.\venv\Scripts\python.exe -m pulsegrid.init_reader
wsl.exe -d Ubuntu -- docker compose ps
```

Keep the generated passwords in the ignored .env. For an existing .env,
ensure POSTGRES_PASSWORD and WRITER_PASSWORD contain distinct random hex
values. Keep them stable across restarts. PostgreSQL initializes roles and
tables from db/001_telemetry.sql only when its volume is empty. Changing
.env alone does not rotate database passwords. Avoid printing resolved Compose
configuration or sharing container environment details.

PostgreSQL 17.9 uses a dedicated network, loopback port 55432, 384 MiB
memory limit, half a CPU and a separate persistent volume.
Kafka 4.1.2 runs as a combined broker and controller with one CPU and a
1 GiB memory limit. Only the broker port is published on 127.0.0.1:9092.
Keep that port free. The local plaintext listener assumes a trusted laptop.
For startup failures check `wsl.exe -d Ubuntu -- docker compose logs --tail 50 kafka`.

## Run

```powershell
.\venv\Scripts\python.exe -m pulsegrid --seed 42
.\venv\Scripts\python.exe -m pulsegrid --seed 42 --paced
```

Each command runs a separate batch of 100 ticks for veh-0001 through
veh-0010. The default sends as quickly as possible. The paced option
targets one tick per second for about 100 seconds. Both use a simulated
clock starting at 2026-01-01T00:00:00Z and per-vehicle sequences 0–99.
The seed, schema, vehicle and simulated timestamp determine each UUIDv5.
Repeating a seed deliberately publishes identical events again.

The first run creates telemetry.raw with three partitions, replication
factor one, 24-hour retention and 100 MiB per partition. Kafka removes
closed segments asynchronously, so these are approximate storage limits.
The key is the UTF-8 vehicle ID. Keep this topic exclusive to one run at a time.
The verifier snapshots end offsets before sending, waits for acknowledgements,
then reads the new range without committing offsets. It checks each payload,
key, vehicle partition, sequence and ID against the generated batch.
Success reports 1,000 verified events and zero rejections. A bad record stops
the run with a partition, offset and reason. Fix the source before rerunning.
Earlier records remain on disk and are outside the next verification range.

The [v1 contract](architecture.md#telemetry-event-contract) applies. Local
limits are 4,096 bytes per event, source identifiers of 1–64 ASCII letters,
digits, underscores or hyphens, signed 64-bit nonnegative sequences and a
maximum odometer of one billion km. The simulator omits optional coordinates.

## Persist and replay

After the first simulator run, use PowerShell from the project root.

```powershell
.\venv\Scripts\python.exe -m pulsegrid.processor
.\venv\Scripts\python.exe -m pulsegrid --seed 42
.\venv\Scripts\python.exe -m pulsegrid.processor
'SELECT count(*), count(DISTINCT event_id), count(DISTINCT vehicle_id) FROM telemetry;' | wsl.exe -d Ubuntu -- docker compose exec -T postgres psql -U postgres -d pulsegrid
'SELECT topic, partition_id, record_offset, reason FROM rejected_events ORDER BY received_at DESC LIMIT 10;' | wsl.exe -d Ubuntu -- docker compose exec -T postgres psql -U postgres -d pulsegrid
```

Run only one processor at a time. It manually assigns all three partitions
and drains to the end offsets observed at startup. Later arrivals wait for
the next run. Group pulsegrid-postgres-v1 starts at the earliest retained
record on first use, then resumes at its committed offsets. With only seed
42 in history, expect 1,000 rows and 10 vehicles after replay. The original
row wins on ID conflicts. New seeds create additional IDs.

Each batch of up to 250 messages writes valid rows and sanitized rejection
reasons in one transaction. Only after commit does the writer synchronously
commit the next offsets. An interrupted acknowledgement can repeat a batch.
Primary keys deduplicate both telemetry and rejected Kafka coordinates.
Database connection failures get up to three attempts. Counts cover the
last attempt. On a persistent error, check service health, disk space and
credentials, then rerun the processor. If offsets have expired, investigate
retention before recovery. Keep the Kafka and database volumes together.
PostgreSQL rows persist until manually removed. Monitor disk usage for
long-running experiments.

## Read API

For an existing Phase 3 installation, update the virtual environment and
provision the reader once. The following also works with Kafka stopped.

```powershell
.\venv\Scripts\python.exe -m pip install -r requirements.txt
wsl.exe -d Ubuntu -- docker compose up -d --wait postgres
.\venv\Scripts\python.exe -m pulsegrid.init_reader
.\venv\Scripts\python.exe -m pulsegrid.api
```

The setup command adds READER_PASSWORD to the ignored .env if missing,
creates the reader role if needed, installs the anomaly schema, grants SELECT
on telemetry and findings, and installs the history index. Rerun it when
upgrading from Phase 4 or after creating a new volume. It does not change
an existing password. The API uses READER_PASSWORD from the process environment
or .env and connects as pulsegrid_reader on 127.0.0.1:55432. Its queries have
a three-second timeout. The server binds to 127.0.0.1 only. Set
PULSEGRID_API_PORT to override port 8000. Keep this unauthenticated service local.

Open [Swagger UI](http://127.0.0.1:8000/docs) for interactive requests.
Its assets are local. The schema is at /openapi.json. In a second PowerShell:

```powershell
$base = 'http://127.0.0.1:8000'
Invoke-RestMethod "$base/health"
Invoke-RestMethod "$base/ready"
Invoke-RestMethod "$base/fleet/summary"
Invoke-RestMethod "$base/vehicles"
Invoke-RestMethod "$base/vehicles/veh-0001"
Invoke-RestMethod "$base/vehicles/veh-0001/telemetry?start=2026-01-01T00:00:00Z&end=2026-01-01T00:01:00Z&limit=10&offset=0"
```

Health checks process liveness. Readiness checks telemetry access and returns
503 on database failure. A malformed ID or invalid history filter returns 422.
Unknown vehicles and missing latest observations return 404.

Reporting counts vehicles with recorded observations regardless of age.
Positive speed means moving. Stationary vehicles are idle with ignition on
and off otherwise. Check event_time for freshness. Location is null when
the latest observation lacks coordinates, including the default simulation.

History is newest first with descending event ID as the tie breaker.
Use timezone-aware timestamps with inclusive start and exclusive end, at
most 31 days apart. Encode a positive offset's plus sign as %2B. One bound
implies a 24-hour window. Omitting both returns the 24 hours through the
latest event. Limit defaults to 50 (1–100), offset to 0 (0–10000). Increase
offset by limit while has_more is true. Narrow the window for deeper pages.
Concurrent inserts can shift offset-based pages.

Stop the API with Ctrl+C before stopping PostgreSQL.

## Live dashboard and alert queries

Start Kafka, PostgreSQL and the API as described in the [quick start](../README.md).
In a second PowerShell tab run the UI.

```powershell
.\venv\Scripts\python.exe -m streamlit run dashboard.py --server.address 127.0.0.1
```

Open [PulseGrid](http://127.0.0.1:8501). In a third tab run the drive.
It owns the writer loop. Avoid running the standalone processor concurrently.

```powershell
.\venv\Scripts\python.exe -m pulsegrid.demo --ticks 150 --seed 82
```

By default, the demo starts at current UTC. For replay add the same
`--start 2026-01-02T00:00:00Z` to both drives and keep the same seed.
Older drives may be outside the visible time window. Start and stop
instructions for a guided walkthrough are in [the pilot brief](product.md).

GET /fleet/window takes minutes from 1 to 60 and an optional vehicle.
The map and analytics use up to 100 readings per vehicle in that window.
The alert list shows the latest 12 findings. GET /anomalies supports
vehicle, limit, offset and an optional pair of start and end timestamps
spanning up to 31 days. Both filters use measurement time.

```powershell
Invoke-RestMethod 'http://127.0.0.1:8000/fleet/window?minutes=5&vehicle=veh-0003'
Invoke-RestMethod 'http://127.0.0.1:8000/anomalies?vehicle=veh-0003&limit=12'
.\venv\Scripts\python.exe -m pulsegrid.evaluate
```

## Tests and resource checks

For an isolated run use [the QA procedure](verification.md). The following
commands target the currently running local stack.

```powershell
.\venv\Scripts\python.exe -m pytest -q
$env:PULSEGRID_INTEGRATION = '1'
try { .\venv\Scripts\python.exe -m pytest -q } finally { Remove-Item Env:PULSEGRID_INTEGRATION }
wsl.exe -d Ubuntu -- docker stats --no-stream pulsegrid-kafka-1 pulsegrid-postgres-1
```

The first command skips service integration. The opt-in suite needs both
containers and the reader role. It uses disposable topics, session-local
table copies and rollback-only API fixtures. To measure load, run the stats
command in a second terminal during a paced batch. Container measurements
exclude Windows Python and the WSL VM overhead.

## Shutdown

```powershell
wsl.exe -d Ubuntu -- docker compose down
```

This preserves both volumes. For an intentional reset only, use
`wsl.exe -d Ubuntu -- docker compose down --volumes` to erase the project's
local Kafka history and PostgreSQL data. Restart with the Compose up command.

## Updating versions

Use a fresh project virtual environment for dependency upgrades. Update
the requested packages, regenerate requirements.txt from pip freeze in
UTF-8, check the diff and run pip check and both test modes. For Kafka,
pull the desired official apache/kafka tag, copy its reported digest into
compose.yaml alongside the tag, then verify startup, the broker version
in logs and the full integration suite before adopting the update.
