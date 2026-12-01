# E4 - Fault Injection and Recovery Testing

Date: 1 December 2026

## Experimental design
Three fault scenarios were tested under continuous vaccination and sensor ingestion. Each experiment used a 300-second baseline, approximately 120-second fault interval, and 300-second recovery observation.

## Verified results

| Metric | F1: YugabyteDB yb2 | F2: RabbitMQ rabbit2 | F3: Worker |
|---|---:|---:|---:|
| Successful run | E4-F1-dbb4d03ee815 | E4-F2-4ddcb75634f3 | E4-F3-ab101b4de3ce |
| Fault injected | Yes | Yes | Yes |
| Restoration command succeeded | Yes | Yes | Yes |
| Docker restoration command duration (s) | 1.703 | 1.020 | 1.779 |
| Peak sampled queue backlog (batches) | 1526 | 904 | 1461 |
| Observed API health failures | 0 | 0 | 0 |
| Vaccinations sent and stored | 22000 | 22000 | 22000 |
| Sensor readings sent and stored | 1910 | 1910 | 1910 |
| Missing acknowledged records | 0 | 0 | 0 |

Total verified across three independent runs: 66000 vaccinations plus 5730 sensor readings = 71730 stored records.

## Interpretation
All three experiments preserved run-scoped record integrity. Every recorded API health sample returned HTTP 200. RabbitMQ queues subsequently drained and affected services were restored.

## Limitations
API health checks establish endpoint availability, not database transaction availability. Docker restart command duration is not service-readiness recovery time. Queue maxima are sampled rather than exact peaks. Backlogs were already increasing during baseline periods, so the entire increase cannot be attributed to fault injection. Reconciliation is scoped to generated run IDs and does not establish global absence of phantom records. Earlier failed or aborted attempts are excluded from the successful-run comparison.

## Evidence
Fault logs and coordinator summaries: artifacts/m4/e4/E4-F1-dbb4d03ee815, E4-F2-4ddcb75634f3, E4-F3-ab101b4de3ce.
Ingestion and reconciliation evidence: artifacts/m4/e1/E1-7205dfe3b315, E1-6c084526cca1, E1-64dcbf728f05.
