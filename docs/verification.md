# Local verification record

## Reproduce the checks

Use Windows PowerShell from the project root with the [local environment](local-development.md)
already installed. Stop the normal demo and its Compose stack before QA.
Both stacks use the same loopback ports. The QA project has its own network
and named volumes. It leaves synthetic QA rows there for inspection.

```powershell
.\venv\Scripts\python.exe -m pip check
.\venv\Scripts\python.exe -m pytest -q
.\venv\Scripts\python.exe -m pulsegrid.evaluate
wsl.exe -d Ubuntu -- docker compose -p pulsegridqa up -d --wait --wait-timeout 120
.\venv\Scripts\python.exe -m pulsegrid.init_reader
$env:PULSEGRID_INTEGRATION = '1'
try { .\venv\Scripts\python.exe -m pytest -q } finally { Remove-Item Env:PULSEGRID_INTEGRATION }
.\venv\Scripts\python.exe -m qa.run
wsl.exe -d Ubuntu -- docker compose -p pulsegridqa down
```

The load command checks the QA port assignments before running. It creates
a unique Kafka topic, prints its synthetic seed, starts a local API on
18004 and deliberately terminates a child writer immediately after its first
database commit. Use normal Python with assertions enabled. The child exit
code 73 is expected. The run removes its Kafka topic and stops its API.
Do not use this load command on a customer installation.

## Observed results on the local laptop

| Check | Result |
| --- | --- |
| Container-free suite at pre-publication review | 60 passed, 4 integration checks skipped in 6.66 s |
| Full suite after UTC display changes | 64 passed, 0 failed in 25.59 s |
| Recovery after process exit before Kafka acknowledgement | 10 redelivered, zero additional rows |
| Paced exercise | 30 batches of 20 in 60.02 s and 30 successful fleet-window HTTP reads |
| Redelivery and replay | 600 distinct telemetry rows after replay of all 600, 11 unique findings |
| End-to-end | Live API data rendered by Streamlit AppTest for 10 vehicles with map and alerts |
| HTTP smoke | API readiness, Streamlit health and root returned 200 on Windows loopback |
| Docker | Healthy single KRaft broker and PostgreSQL, ports 9092 and 55432 on loopback |

The first 10 records of the timed workload repeat the crash batch.
The first QA run completed its checks but encountered a Kafka client lifetime
error during topic cleanup. After fixing cleanup the entire exercise passed.
The QA project was stopped with its volumes preserved.

The load exercise preceded the six UTC and freshness regression cases.
A later live check in Edge using India time showed UTC chart ticks and
automatic updates from 120 to 160 observations. After the previous drive
ended, the historical warning correctly reflected the stale readings.

### Synthetic event classification

Training uses 2,000 unmodified synthetic observations with seed 710.
Evaluation uses a different 2,000 observations (seed 902). Seed 901
controls background noise and 200 fault injections, split equally between
overspeed, overheating, low fuel, low voltage and subtle temperature increases.
Each event contributes once per method regardless of its alert count.

| Detector | TP | FP | FN | TN | Precision | Recall | F1 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rules | 121 | 1 | 79 | 1799 | 99.18% | 60.50% | 75.16% |
| Gaussian | 105 | 1 | 95 | 1799 | 99.06% | 52.50% | 68.63% |
| Either | 177 | 2 | 23 | 1798 | 98.88% | 88.50% | 93.40% |

The generator deliberately includes obvious threshold crossings and some
overlapping normal and fault distributions. These results describe one
simulated holdout. There is no evidence of real fleet accuracy.

### Resource and exposure review

Three Docker stats samples during the successful run gave these readings.

| Sample | Kafka MiB | PostgreSQL MiB | Combined MiB |
| --- | ---: | ---: | ---: |
| 1 | 416.70 | 59.54 | 476.24 |
| 2 | 486.60 | 59.56 | 546.16 |
| 3 | 417.30 | 60.11 | 477.41 |

Kafka CPU samples ranged from 1.77% to 98.44% and PostgreSQL from 0% to
0.04%. A separate idle HTTP check measured 58 MiB for Uvicorn and 61.6 MiB
for the Streamlit server before an interactive browser session. No total
system or peak memory measurement was made. Docker Desktop, WSL, browser,
simulator and test processes consume additional memory.

Loopback bindings were checked for containers and both web servers.
The ignored .env password values were checked against Git-visible files,
QA container logs and selected API responses. No matches were found.
Tests verify denied database writes and no rejection-table access for the
reader. Local administrators can inspect Docker environment settings.
This limited review does not establish production security.

### Unverified

No multi-hour soak, capacity limit, failover, full host power-loss test,
multi-user browser rendering audit, customer deployment, independent
security audit or real-world detector evaluation was performed. Streamlit
component tests use AppTest. The Edge check covered one local browser
session. Refresh timing under load remains unmeasured.
Only PostgreSQL and Kafka run in Docker. The application runs in Windows
Python as described in the local guide.
