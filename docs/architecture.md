# PulseGrid MVP Architecture

## Purpose and boundaries

PulseGrid demonstrates a local-first pipeline that accepts synthetic vehicle
telemetry, validates and processes events, identifies operational anomalies,
and serves current operational views. Phase 1 defines the architecture and
contracts; it does not implement services, deploy containers, or install
dependencies.

The MVP is not a vehicle-control system and does not send commands to vehicles.
It uses synthetic data only. Driver identity, customer details, and other
personal information are not part of the telemetry contract.

## Components

| Component | Responsibility |
| --- | --- |
| Synthetic simulator | Generates deterministic, configurable event streams; publishes JSON to Kafka. |
| Kafka (single broker, KRaft) | Buffers events between generation and processing. The `telemetry.raw` topic is keyed by `vehicle_id`. |
| Processor | Consumes events, validates their schema and values, applies idempotent persistence, evaluates anomaly rules, and advances offsets only after database commit. |
| PostgreSQL | Stores accepted telemetry and anomaly records, with a unique event identifier as the deduplication boundary. |
| FastAPI | Exposes read-only endpoints for health and operational views, such as latest vehicle state, fleet summaries, and anomalies. |
| Streamlit | Displays the operator dashboard by calling FastAPI; it does not connect directly to PostgreSQL or Kafka. |

For local development, Compose will run only the required services: one
lightweight Kafka broker in KRaft mode, PostgreSQL, and the application
processes. Resource limits and conservative Kafka/PostgreSQL defaults should
be selected when the Compose implementation is added. Avoid optional
infrastructure such as a schema registry, distributed cache, or separate
monitoring stack in the initial setup.

## Data flow and delivery semantics

1. The simulator creates a versioned telemetry event and sends it to
   `telemetry.raw`, using `vehicle_id` as the Kafka key. Events for a vehicle
   therefore share a partition and preserve partition order.
2. The processor parses the JSON and validates the schema version, required
   fields, types, units, and value ranges. Invalid records are rejected with a
   structured reason and must not be written as accepted telemetry.
3. For a valid event, the processor starts a PostgreSQL transaction, inserts
   the telemetry row, evaluates the anomaly rules, writes any resulting
   anomaly records, and commits the transaction.
4. Only after the database commit does the processor commit the Kafka offset.
   If it crashes between these steps, Kafka can deliver the event again. A
   unique constraint on `event_id` (and idempotent processing) makes that
   retry safe. A repeated event must not produce another telemetry row or
   duplicate anomaly records.
5. FastAPI reads persisted data and returns bounded, validated responses.
   Streamlit periodically refreshes views through the API.

This is **at-least-once delivery with idempotent database effects**, not a
distributed atomic transaction or an exactly-once guarantee. Kafka partition
ordering does not guarantee that event timestamps are monotonic: late,
replayed, or out-of-order events should be retained with their original
timestamps and handled explicitly by query and anomaly logic.

### Invalid records and recovery

Validation failures should be observable with a reason and safe event
metadata, without logging full payloads or sensitive values. The implementation
should define a bounded retry policy for transient database failures and a
clear operational path for permanently invalid records (for example, a
dedicated invalid-event topic with restricted retention). It must not silently
skip an event or commit its offset before the failure is recorded. Retry and
invalid-event handling are implementation details to settle before the
processor is deployed.

## Telemetry event contract

The canonical event is UTF-8 JSON. The first schema is identified by
`schema_version: 1`. Unknown versions are rejected rather than guessed. The
event contains measurements and source metadata only; it must not contain
driver or customer identity.

Example:

```json
{
  "schema_version": 1,
  "event_id": "018f3c7a-8d16-7b6e-9f4d-6a1a2e8c0001",
  "vehicle_id": "veh-0007",
  "source": "synthetic-simulator",
  "event_time": "2026-01-15T12:34:56.789Z",
  "sequence": 1842,
  "location": {
    "latitude": 47.6062,
    "longitude": -122.3321
  },
  "speed_kph": 42.5,
  "heading_deg": 180.0,
  "odometer_km": 12843.7,
  "fuel_pct": 63.0,
  "engine_temp_c": 91.2,
  "battery_voltage_v": 13.9,
  "ignition_on": true
}
```

### Fields and validation

| Field | Type | Required | Rules |
| --- | --- | --- | --- |
| `schema_version` | integer | Yes | Must equal `1` for this contract. |
| `event_id` | UUID string | Yes | Stable across retries; unique for each emitted event. |
| `vehicle_id` | string | Yes | Non-empty, bounded length, from the synthetic fleet identifier set. Used as Kafka key. |
| `source` | string | Yes | Non-empty, bounded identifier for the event producer; no credentials or arbitrary payloads. |
| `event_time` | RFC 3339 timestamp string | Yes | Must include a UTC offset; normalize to UTC for storage. |
| `sequence` | non-negative integer | Yes | Monotonically increasing per simulated vehicle during a run; useful for detecting gaps, not a replacement for event identity. |
| `location` | object or `null` | No | If present, both coordinates are required; latitude is in `[-90, 90]`, longitude in `[-180, 180]`. |
| `speed_kph` | number | Yes | Finite and in `[0, 300]`. |
| `heading_deg` | number or `null` | No | Finite and in `[0, 360)` when present. |
| `odometer_km` | number | Yes | Finite and non-negative. |
| `fuel_pct` | number or `null` | No | Finite and in `[0, 100]` when present. |
| `engine_temp_c` | number or `null` | No | Finite; initial MVP acceptance range `[-40, 250]`. |
| `battery_voltage_v` | number or `null` | No | Finite; initial MVP acceptance range `[0, 100]`. |
| `ignition_on` | boolean | Yes | Explicit true or false. |

All numeric values must be finite (not NaN or infinity). Optional measurements
may be `null`; absent optional values have the same meaning as unavailable and
must not be treated as zero. Unknown properties should be rejected in version
1 so misspellings do not pass silently. Set maximum event size and string
lengths in the implementation to guard resource usage.

`event_time` is when the measurement was observed. The processor should record
a separate ingestion/processing timestamp in storage; it must not overwrite
the measurement time. Rules that compare measurements across events must
account for late or out-of-order arrivals. Bounds above are contract-level
sanity bounds, not statements of vehicle capability; revise them only through
a documented schema/rule change.

### Anomaly examples

The initial processor can produce explainable rule-based findings, such as
speed above a configured operational threshold, engine temperature above a
configured threshold, an odometer decrease for the same vehicle, a sequence
gap, or an unusually long period without telemetry. Store a stable anomaly
type, event/vehicle reference, detection time, severity, and concise reason.
Thresholds should be explicit configuration and tests should cover boundary
values. A rule must define how late data is treated; do not assume Kafka
arrival order is event-time order.

## Persistence and API outline

PostgreSQL should have logical records for accepted telemetry and anomalies.
Telemetry has a unique constraint on `event_id`; anomaly identity should be
stable for a given event and rule so processing a duplicate cannot duplicate
findings. Index at least vehicle and event time for recent-vehicle views, and
anomaly detection time/severity for the dashboard. Retention and any
aggregation tables should be explicit decisions rather than unbounded growth.

FastAPI should initially provide health/readiness and read-only fleet summary,
latest vehicle telemetry, and anomaly-list views. Apply pagination and bounded
time ranges. Validate query parameters and response shapes, return appropriate
client errors for invalid input, and avoid returning raw internal errors or
database details. Streamlit should call these endpoints and display stale or
unavailable state clearly instead of presenting it as live data.

## Security and privacy

- Use generated synthetic identifiers and values; do not ingest or commit
  real vehicle or person data.
- Bind local service ports to loopback where practical. Do not expose the
  Kafka broker, PostgreSQL, or development dashboard to public networks.
- Keep credentials in environment variables or an untracked local secrets
  file. Commit only a safe example configuration with placeholders if one is
  introduced. Never log passwords, tokens, or complete sensitive payloads.
- Restrict database credentials by service and grant the processor only the
  writes it needs; API access should be read-only where practical.
- Validate inputs, bound payload and query sizes, use parameterized database
  operations, and return sanitized errors.
- Local development may use simplified authentication, but deployment beyond
  a trusted machine requires authentication, TLS, managed secrets, network
  policy, and a review of data retention and access controls.

## Testing strategy

Use Pytest with deterministic synthetic fixtures. Tests should not require
external network access or depend on wall-clock timing.

- **Unit:** schema validation, range and null behavior, anomaly rule
  boundaries, out-of-order timestamps, and deterministic simulation with a
  fixed seed/time.
- **Persistence:** duplicate event insertion, transaction rollback, stable
  anomaly identity, and offset-after-commit behavior.
- **API:** valid responses, pagination/time bounds, invalid parameters, and
  sanitized errors.
- **Integration:** a small local Kafka/PostgreSQL path when Compose support is
  implemented; keep fast unit tests runnable without containers.

The exact test command planned for the Python project is
`python -m pytest`. Record Python 3.12 and dependency/service image versions
explicitly as the implementation is introduced.

## Reproducibility and operations

Use a configured random seed, deterministic event-ID generation, and an
explicit simulation clock so the same inputs produce the same event sequence
and IDs in tests. A retry of one emitted event must always reuse its original
ID. Version the event schema and document changes; do not silently reinterpret
old messages. Pin Python dependencies and container image versions when
implementation begins. Provide safe defaults, health checks, bounded local
data volumes, and documented reset behavior for any future Compose setup. No
containers or dependencies are started or installed in this Phase 1 work.
