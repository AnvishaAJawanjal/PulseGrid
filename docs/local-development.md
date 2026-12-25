# Local Kafka verification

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
wsl.exe -d Ubuntu -- docker compose config -q
wsl.exe -d Ubuntu -- docker compose pull
wsl.exe -d Ubuntu -- docker compose up -d --wait --wait-timeout 120
wsl.exe -d Ubuntu -- docker compose ps
```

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

## Tests and resource checks

```powershell
.\venv\Scripts\python.exe -m pytest -q
$env:PULSEGRID_INTEGRATION = '1'
try { .\venv\Scripts\python.exe -m pytest -q } finally { Remove-Item Env:PULSEGRID_INTEGRATION }
wsl.exe -d Ubuntu -- docker stats --no-stream pulsegrid-kafka-1
```

The first command skips Kafka. The opt-in suite runs two batches on a unique
test topic and deletes that topic afterwards. To measure load, run the stats
command in a second terminal during a paced batch. Container measurements
exclude Windows Python and the WSL VM overhead.

## Shutdown

```powershell
wsl.exe -d Ubuntu -- docker compose down
```

This preserves the broker volume. For an intentional reset only, use
`wsl.exe -d Ubuntu -- docker compose down --volumes` to erase the project's
local Kafka history. Start again with the setup up command.

## Updating versions

Use a fresh project virtual environment for dependency upgrades. Update
the requested packages, regenerate requirements.txt from pip freeze in
UTF-8, check the diff and run pip check and both test modes. For Kafka,
pull the desired official apache/kafka tag, copy its reported digest into
compose.yaml alongside the tag, then verify startup, the broker version
in logs and the full integration suite before adopting the update.
