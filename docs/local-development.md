# Local Kafka verification and PostgreSQL persistence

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

## Tests and resource checks

```powershell
.\venv\Scripts\python.exe -m pytest -q
$env:PULSEGRID_INTEGRATION = '1'
try { .\venv\Scripts\python.exe -m pytest -q } finally { Remove-Item Env:PULSEGRID_INTEGRATION }
wsl.exe -d Ubuntu -- docker stats --no-stream pulsegrid-kafka-1 pulsegrid-postgres-1
```

The first command skips both services. The opt-in suite uses disposable
topics and session-local copies of the PostgreSQL tables. To measure load, run the stats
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
