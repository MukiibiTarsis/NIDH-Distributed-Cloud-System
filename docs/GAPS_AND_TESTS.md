

\# NIDH Milestone 3 — Verification and Evidence Log



Date: 30 November 2026



\## 1. Verified functional tests



| Requirement | Evidence | Result |

|---|---|---|

| Batch ingestion | HTTP 200 and acknowledged=true | PASS |

| Three logical partitions | vaccination.q0, q1, q2 | PASS |

| Three broker nodes | rabbitmqctl cluster\_status | PASS |

| Broker quorum | q0 retained leader and follower with rabbit2 offline | PASS |

| Broker failure | New batch acknowledged and processed while rabbit2 offline | PASS |

| Broker recovery | All three nodes returned; no alarms or partitions | PASS |

| Distributed database | Three-node YugabyteDB cluster; single-node recovery tested | PASS |

| Duplicate prevention | Repeated records did not create duplicate vaccination rows | PASS |

| Validation/rejection | Invalid vaccine and dose records rejected | PASS |

| Read projection | PostgreSQL district and facility summaries verified | PASS |

| Projection idempotency | Projector restart did not double-count records | PASS |

| Dashboard | Browser displayed correct vaccination summaries | PASS |

| Synthetic generator | Pydantic validation and successful ingestion | PASS |

| Batch outcome verification | Five STORED, zero pending | PASS |

| Monitoring | Worker throughput, error count and batch latency logged | PASS |

| Queue backlog | Three queues showed zero ready and unacknowledged messages | PASS |

| Mock authorization | Protected API requests tested | PASS |

| Docker Compose | Eleven containers running | PASS |



\## 2. Selected evidence



\### Synthetic batch verification



Batch:

SYN-BATCH-abd8c833-a596-5723-bb34-42bae5874c28



Result:

\- Expected: 5

\- STORED: 5

\- Pending: 0



\### Broker failure experiment



Stopped:

rabbit2



Surviving nodes:

rabbit1 and rabbit3



Observed:

\- No cluster alarms or network partitions

\- vaccination.q0 retained quorum

\- API acknowledged a newly submitted batch

\- Batch completed with five DUPLICATE outcomes

\- rabbit2 subsequently restarted successfully

\- All three brokers returned to running status



Interpretation:

This demonstrates continued processing during the tested

single-broker outage. It does not demonstrate five new

vaccinations stored during that outage.



Quorum status for q1 and q2 was not separately captured

during the outage.



\### Monitoring observation



Test batch size: 10 records



Observed worker metrics:

\- Reported throughput: 0.18 records/second

\- Processing errors: 0

\- Batch-processing latency: 1684.39 ms



These values are from one functional test.

The throughput includes worker idle time.



They are not capacity benchmarks or p95 measurements.



\### Queue backlog



After batch processing:

\- vaccination.q0: 0

\- vaccination.q1: 0

\- vaccination.q2: 0



All three queues had zero ready and unacknowledged messages

at the time of inspection.



\## 3. Remaining limitations



\- Authentication uses development-only mock tokens.

\- Production TLS and encrypted storage are not implemented.

\- PostgreSQL reporting storage is single-node.

\- Redis is not currently integrated into the read path.

\- Dashboard reports vaccination counts, not population-based

&#x20; coverage percentages.

\- Worker metrics reset when the worker restarts.

\- The projector rescans historical outbox events.

\- Poison-message dead-letter handling is incomplete.

\- Comprehensive Annex B sensor, skew and conflict scenarios

&#x20; have not been demonstrated.

\- The generator's fixed seed does not reproduce timestamps.

\- A fresh installation from empty Docker volumes has not

&#x20; been fully validated.

\- Formal p95, RTO, RPO and scaling experiments have not

&#x20; been performed.



\## 4. Submission evidence still required



\- Confirm the final repository contains all required files.

\- Review README and startup instructions.

\- Verify contribution and third-party disclosures.

\- Capture screenshots or terminal evidence where needed.

\- Record the demonstration video of no more than 5 minutes.

\- Review the examination's Annex B requirements before

&#x20; asserting complete synthetic-data coverage.



\## 5. Evidence integrity



Only tests actually performed may be reported as PASS.



Do not claim production readiness, guaranteed zero data loss,

or measured recovery objectives from these functional tests.



The formal Milestone 4 performance and failure experiments

remain separate from the Milestone 3 prototype verification.
