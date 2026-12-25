# PulseGrid pilot brief

## Five-minute demonstration

Follow the [startup instructions](../README.md) using a trusted local laptop.
This demo uses synthetic coordinates, identifiers and measurements throughout.

1. Open the dashboard and start the drive. It publishes ten observations
   every two seconds for 150 ticks. The map redraws every five seconds
   while the page is open. Each vehicle follows a synthetic circular route.
2. Select veh-0008 and the last minute. Its first battery reading is 11.8 V.
   The unusual-reading alert comes from the statistical detector. Show the
   voltage and timestamp in Swagger using GET /vehicles/veh-0008/telemetry.
3. Select veh-0003. An injected temperature of 118 °C occurs on tick 1 and
   every 24 ticks thereafter. One observation can raise both a rule alert
   and a model alert. Compare those explanations with the latest reading.
4. Select veh-0005 to inspect a 114 km/h spike. Return to all vehicles and
   compare the speed traces, current fuel bars and stationary vehicle count.
5. Stop the drive. Wait more than 20 seconds and show the historical-data
   warning. The operator can still inspect persisted readings and alerts.
   Stop the dashboard, API and local containers as described in the README.

Keep the verification batch and live drive separate. The batch simulator
deliberately omits coordinates. Running a historical drive alongside newer
measurements may place its records outside the selected window.

## Who might use it

| User | Decision to demonstrate | Pilot measurement |
| --- | --- | --- |
| Dispatch lead | Which vehicles need a status check? | Time to locate the last observation and its age |
| Maintenance coordinator | Which high-temperature events deserve inspection? | Confirmed findings per reviewed alert |
| Fleet analyst | How do routes and fuel readings compare across shifts? | Time to retrieve the requested historical sample |

The current product shows observations and flags unusual values. Drivers
and maintenance professionals retain responsibility for operational decisions.

## Pricing hypotheses to test

Start with interviews and a supervised synthetic demonstration. After the
deployment gates below are met, test a 30-day assisted pilot at **US$250**
for up to 25 vehicles. Compare interest in a **US$49 monthly site fee plus
US$4 per active vehicle** against a flat **US$149 per month** for up to
25 vehicles. At 25 active vehicles the two proposed subscriptions cost
the same. Quote device integration, connectivity and on-site support
separately. These are proposed experiments without market or revenue
validation. Track support hours, infrastructure cost, retention and alert
review time before committing to pricing.

## Proposed customer deployment gates

- Obtain explicit approval for data sources, purposes, retention, deletion
  and location access. Review jurisdiction-specific obligations with counsel.
  Keep this repository synthetic. Isolate any future customer environment.
- Require authenticated access, tenant isolation, least-privilege roles
  and an audit trail. Test cross-tenant access denial and offboarding.
- Protect transport and storage, use managed secrets with rotation, and
  restrict network access. Disable public debug and documentation routes.
- Define service objectives, alert ownership and incident response. Rehearse
  backup restoration, rollback, schema migration and broker recovery.
- Define data quality and freshness thresholds, late-event policy and
  handling for duplicate IDs carrying different measurements.
- Benchmark the actual workload, test failover, plan capacity and disk
  retention, review dependency licenses and perform a security assessment.
- Validate detectors on authorized, independently labeled pilot observations.
  Review error costs with operators, monitor drift and version thresholds.
  Keep humans in the decision loop. No automatic vehicle control is supported.

No deployment gate above has been certified for a customer installation.
