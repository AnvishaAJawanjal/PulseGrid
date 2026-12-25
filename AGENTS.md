# PulseGrid Contributor Instructions

## Project status and scope

PulseGrid is planned as a local-first fleet telemetry and operations
intelligence platform. The current Phase 1 deliverable is architecture and
project documentation only. Do not treat the documented architecture as
implemented, and do not add later-phase services or infrastructure unless the
task explicitly asks for them.

Work only inside the PulseGrid project folder. Use synthetic vehicle data;
never add real fleet, driver, location, or customer data.

## Planned technology baseline

- Python 3.12 for application and test code.
- FastAPI for the read API and Streamlit for the operator dashboard.
- Apache Kafka in single-broker KRaft mode for local development.
- PostgreSQL for durable processed telemetry and anomaly records.
- Docker Compose for local orchestration.
- Pytest for automated tests.

Keep the local setup suitable for a Windows 11 laptop with WSL2, Docker
Desktop, and 8 GB of RAM. Prefer one Kafka broker and modest resource use.
Do not install packages, start containers, or require cloud services as part
of documentation-only work.

## Development practices

- Validate incoming telemetry at the boundary. Reject malformed or
  unsupported schema versions; do not silently coerce invalid values.
- Use UTC timestamps, explicit units, bounded numeric values, and stable
  identifiers. Keep event payloads free of personal information and secrets.
- Treat Kafka delivery as at-least-once. Persist processed events using a
  unique event identifier so retries do not create duplicate database rows.
- Commit a Kafka offset only after the database transaction commits. A crash
  between those operations may cause redelivery; database uniqueness must
  make that safe.
- Keep secrets out of source control and logs. Local configuration should use
  environment variables or an untracked local environment file. Do not expose
  development services publicly.
- Make synthetic-data runs reproducible with an explicit random seed, stable
  event IDs, and fixed time inputs in tests.
- Keep changes focused, typed, and documented. Add tests for changed behavior;
  do not test implementation details or unrelated behavior.

## Validation and tests

When application code is added, run commands from the project root using the
Python 3.12 environment. The intended test command is:

```text
python -m pytest
```

Tests should cover at least:

- valid and invalid telemetry payloads, including bounds and schema versions;
- duplicate event delivery and database uniqueness behavior;
- event processing and anomaly rules using deterministic synthetic inputs;
- API response and error behavior;
- dashboard-facing API integration where practical.

For code changes, also run the relevant formatter, linter, and type checks once
those tools are selected and documented in the project configuration. Do not
claim a test or service was run unless it actually was.

## Reproducibility

Keep supported Python version, dependency versions, service image versions,
and schema versions explicit as implementation is added. Prefer locked
dependencies and pinned container images. Document any necessary update
procedure. Tests must not depend on external network access, wall-clock timing,
or real vehicle data.
