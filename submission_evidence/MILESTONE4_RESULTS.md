# NIDH Milestone 4 - Performance and Reliability Evaluation

Date: 1 December 2026

## 1. Scope
Performance, concurrency, reliability, rolling restart, replay, and large-batch testing of the synthetic NIDH distributed prototype.

## 2. Verified experiment results
| Experiment | Result | Evidence |
|---|---|---|
| E1 baseline | Three successful 600-second runs; 54,990 vaccinations and 4,770 sensor readings stored; zero missing acknowledged records | artifacts/m4/e1 |
| E2 burst and stress | 59,600 vaccination records acknowledged and reconciled; p95 HTTP latency 2143.73 ms; backlog-growth warning at 2x; 3x phase not executed | artifacts/m4/e2/E2-348b72779c4c |
| E3 dashboard concurrency | 200 configured virtual users; 11,828 requests; zero HTTP failures; summary p95 12.18 s; facility p95 11.87 s | artifacts/m4/e3/E3-24f519e4fedf |
| E4 fault injection | YugabyteDB, RabbitMQ, and worker failure scenarios; 66,000 vaccinations and 5,730 sensor readings stored; zero missing acknowledged records | artifacts/m4/e4/final_report/E4_RESULTS.md |
| E5 rolling restarts | Six selected-service restarts; 232 API health samples with zero observed failures; 18,330 vaccinations and 1,590 sensor readings stored | artifacts/m4/e5/E5-596e670d6155 |
| E6-A replay | 55 original batches containing 550 vaccination records replayed; all acknowledged; 550 matching vaccination, outcome, and projection rows verified | artifacts/m4/e6/replay |
| E6-C large batches | Two 500-record batches; 1,000 records acknowledged and stored; p95 HTTP latency 2290.37 ms | artifacts/m4/e6/batch_stress/M4-754642c1492f |

## 3. Outstanding requirements
- E6-B: Two concurrent edits for each of 100 children were not demonstrated; the current API exposes no PUT/PATCH child-update endpoint.
- Annex C: Global phantom detection was not demonstrated.
- Annex C: Twenty ACK-then-kill durability cycles were not demonstrated.

## 4. Important limitations
- HTTP acknowledgements confirm broker acceptance, not database commits. Persistence claims rely on separate run-scoped reconciliation.
- Global absence of phantom records is not established.
- E2 triggered a backlog-growth warning at 2x; sustained 3x throughput was not demonstrated.
- E6-C submitted two 500-record batches; the brief experiment does not establish sustained capacity.
- E3 configured virtual users are not necessarily simultaneous in-flight requests.
- API health samples do not prove uninterrupted availability or database transaction availability.
- Docker restart-command durations are not measured service-readiness recovery times.
- E6-A had no independent before-replay database snapshot.
- Earlier failed or degraded attempts should remain available as supporting evidence and must not be described as successful baselines.

## 5. Conclusion
The completed experiments demonstrate successful ingestion, run-scoped persistence, replay protection, and recovery under the tested conditions. Full Milestone 4 compliance remains unverified until the outstanding E6-B and Annex C requirements are addressed or explicitly accepted as limitations.
