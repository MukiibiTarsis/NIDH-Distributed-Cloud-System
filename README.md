#

# \# National Immunisation Data Hub (NIDH)

# \## Milestone 3 — Working Distributed Prototype

#

# \### 1. Project overview

#

# NIDH is a local distributed-systems prototype developed for

# the DSC3219 Cloud and Distributed Computing examination.

#

# The prototype demonstrates durable vaccination-batch ingestion,

# replicated message queues, distributed database storage,

# idempotent processing, read projections, a minimal dashboard,

# synthetic data generation, and basic operational monitoring.

#

# All vaccination records used in this project are synthetic.

#

# This is an educational proof of concept, not a production

# health-information system.

#

# \### 2. Architecture

#

# The prototype contains 13 Docker Compose services (12 persistent services and one permissions initializer):

#

# \- rabbit1, rabbit2, rabbit3: RabbitMQ message brokers

# \- yb1, yb2, yb3: YugabyteDB distributed database nodes

# \- postgres\_read: PostgreSQL reporting database

# \- redis: Redis service (not integrated into the read path)

# \- api: FastAPI ingestion and read service

# \- worker: Vaccination processing service

# \- projector: Transactional-outbox projection service

#

# Data flow:

#

# Synthetic client

# &#x20;   |

# &#x20;   v

# FastAPI ingestion API

# &#x20;   |

# &#x20;   v

# RabbitMQ quorum queues (q0, q1, q2)

# &#x20;   |

# &#x20;   v

# Vaccination worker

# &#x20;   |

# &#x20;   v

# YugabyteDB authoritative database

# &#x20;   |

# &#x20;   v

# Transactional outbox

# &#x20;   |

# &#x20;   v

# Projector

# &#x20;   |

# &#x20;   v

# PostgreSQL read model

# &#x20;   |

# &#x20;   v

# Dashboard

#

# The worker stores vaccination outcomes in YugabyteDB.

# The projector updates PostgreSQL district and facility summaries.

#

# \### 3. Technologies

#

# \- Python and FastAPI

# \- RabbitMQ 4.1

# \- YugabyteDB 2026.1

# \- PostgreSQL 16

# \- Redis 7.4

# \- Docker and Docker Compose

# \- Pydantic and psycopg

#

# \### 4. Requirements

#

# \- Docker Desktop with Docker Compose

# \- Windows with Docker Desktop/WSL2, or Linux

# \- Sufficient CPU, memory, and available disk space

# \- Python 3 for running the local synthetic generator

#

# Actual resource requirements depend on the host and workload.

#

# \### 5. Starting NIDH

#

# From the project root, run:

#

# &#x20;   docker compose up -d --build

#

# This is the primary single-command startup procedure.

#

# It starts the configured infrastructure and application services.

# Startup completion does not guarantee that all distributed

# components have reached application-level readiness.

#

# An alternative staged Bash startup script is provided:

#

# &#x20;   bash scripts/start.sh

#

# Do not run both startup methods unnecessarily.

#

# \### 6. Verify the running containers

#

# Run:

#

# &#x20;   docker compose ps

#

# The expected application topology contains 12 running services, with yb_permissions exiting successfully.

#

# Check the API:

#

# &#x20;   curl http://localhost:8000/health

#

# The health endpoint is a basic availability check, not proof

# that broker durability or database replication is healthy.

#

# \### 7. Verify RabbitMQ

#

# Open the management interface:

#

# &#x20;   http://localhost:15672

#

# Use the RabbitMQ credentials configured in the local .env file.

#

# Check cluster membership:

#

# &#x20;   docker compose exec rabbit1 rabbitmqctl cluster\_status

#

# Expected: three running RabbitMQ nodes.

#

# Check pending messages:

#

# &#x20;   docker compose exec rabbit1 rabbitmqctl list\_queues name messages\_ready messages\_unacknowledged messages

#

# The vaccination queues are:

#

# \- vaccination.q0

# \- vaccination.q1

# \- vaccination.q2

#

# These queues use quorum replication.

#

# \### 8. Verify YugabyteDB

#

# The authoritative database is hosted by the three YugabyteDB

# services: yb1, yb2, and yb3.

#

# Its configured replication factor is 3.

#

# The prototype has been tested with one database node stopped,

# followed by successful reads and writes through the surviving

# database cluster.

#

# A successful container-status check alone does not prove

# replication; inspect YugabyteDB cluster and tablet metadata

# when demonstrating this property.

#

# \### 9. Generate synthetic vaccination records

#

# Generate a five-record batch:

#

# &#x20;   python scripts/generate.py --records 5 --output artifacts/example\_batch.json

#

# The generator supports up to 500 records per batch.

#

# An optional seed can be supplied:

#

# &#x20;   python scripts/generate.py --records 5 --seed test01 --output artifacts/repeatable\_batch.json

#

# The seed reproduces identifiers and vaccination choices.

# Timestamps are generated using the current time.

#

# Only synthetic records must be used.

#

# \### 10. Submit a vaccination batch

#

# On Windows Command Prompt:

#

# &#x20;   curl -i -X POST http://localhost:8000/batches -H "Content-Type: application/json" --data-binary "@artifacts\\example\_batch.json"

#

# A successful HTTP 200 response confirms a broker

# publisher acknowledgement, not necessarily final database storage.

#

# \### 11. Verify batch processing

#

# Replace BATCH\_ID with the returned batch identifier:

#

# &#x20;   curl -H "x-mock-token: synthetic-analyst-token" http://localhost:8000/batches/BATCH\_ID/status

#

# The response reports expected records, processing outcomes,

# and pending records.

#

# Possible outcomes include:

#

# \- STORED

# \- DUPLICATE

# \- REJECTED

#

# A completely processed batch has pending = 0.

#

# \### 12. Read API and dashboard

#

# District summary endpoint:

#

# &#x20;   http://localhost:8000/districts/D001/coverage

#

# This endpoint requires a permitted synthetic mock token.

#

# Dashboard:

#

# &#x20;   http://localhost:8000/dashboard

#

# The dashboard displays:

#

# \- Total stored vaccinations in the read projection

# \- Reporting districts

# \- Reporting facilities

# \- Vaccination counts by district and vaccine

# \- Last successful projection timestamp

#

# The dashboard uses PostgreSQL read projections and refreshes

# periodically.

#

# It reports vaccination counts, not population-based

# coverage percentages.

#

# \### 13. Monitoring

#

# Worker metrics:

#

# &#x20;   docker compose logs --tail=30 worker

#

# Logged metrics include:

#

# \- Processed batches and records

# \- Average throughput since worker startup

# \- Processing error count

# \- Last-batch processing latency

# \- Average batch-processing latency

#

# RabbitMQ queue backlog:

#

# &#x20;   docker compose exec rabbit1 rabbitmqctl list\_queues name messages\_ready messages\_unacknowledged messages

#

# RabbitMQ Management also displays queue statistics.

#

# Worker monitoring counters are process-local and reset

# when the worker restarts.

#

# These measurements are basic operational metrics, not

# formal benchmark results.

#

# \### 14. Verification performed

#

# The following operations were successfully demonstrated

# during development:

#

# \- Durable batch acknowledgement by RabbitMQ

# \- Processing of valid vaccination records

# \- Rejection of invalid vaccines and doses

# \- Duplicate-processing protection

# \- Three-node RabbitMQ cluster membership

# \- Quorum availability with one broker offline

# \- Batch ingestion and processing while one broker was offline

# \- Recovery of the stopped RabbitMQ node

# \- YugabyteDB replication and single-node recovery

# \- PostgreSQL projection and idempotent projector restart

# \- Protected API access with synthetic mock tokens

# \- Functioning vaccination dashboard

# \- Basic worker monitoring

# \- Queue-backlog inspection

# \- Synthetic generator validation using Pydantic

#

# Formal performance and recovery-time benchmarks belong

# to subsequent testing and must not be inferred from

# these functional demonstrations.

#

# \### 15. Known limitations

#

# \- Authentication uses synthetic mock tokens.

# \- Internal traffic does not have production-grade TLS.

# \- PostgreSQL reporting storage is single-node locally.

# \- Redis is deployed but is not integrated into the read path.

# \- The dashboard is intended only for synthetic local data.

# \- The read model is eventually consistent with YugabyteDB.

# \- The projector rescans outbox history and is not optimized

# &#x20; for production-scale workloads.

# \- The worker lacks a comprehensive poison-message dead-letter

# &#x20; handling strategy.

# \- Monitoring is process-local rather than persistent.

# \- Formal throughput, p95 latency, RTO, and RPO measurements

# &#x20; have not been established.

# \- Sensor ingestion, clock-skew handling, version-conflict

# &#x20; resolution, and some advanced Annex B scenarios remain

# &#x20; outside the demonstrated vaccination-only path.

# \- Startup uses Docker Compose without comprehensive

# &#x20; application-readiness gates.

# \- The prototype must not process real patient information.

#

# \### 16. Stopping the application

#

# Stop while retaining persistent data volumes:

#

# &#x20;   docker compose down

#

# WARNING: The following command removes persistent volumes

# and must not be run while required evidence is needed:

#

# &#x20;   docker compose down -v

#

# \### 17. Submission documentation

#

# \- CONTRIBUTIONS.md — individual work and assistance disclosure

# \- THIRD\_PARTY.md — third-party components and references

# \- docs/GAPS\_AND\_TESTS.md — testing evidence and remaining gaps

# \- scripts/generate.py — synthetic vaccination generator

# \- scripts/start.sh — alternative staged startup script

#

# \### 18. References

#

# RabbitMQ clustering:

# https://www.rabbitmq.com/docs/cluster-formation

#

# RabbitMQ quorum queues:

# https://www.rabbitmq.com/docs/quorum-queues

#

# YugabyteDB documentation:

# https://docs.yugabyte.com/


## Current implementation and Milestone 4 verification (2 December 2026)

The current Compose configuration includes three RabbitMQ brokers, three YugabyteDB nodes, PostgreSQL, Redis, the API, vaccination worker, sensor worker, projector, and one-time yb_permissions initializer. The prototype also supports sensor ingestion and version-controlled vaccination corrections.

Milestone 3 frozen revision: git tag m3-prototype (commit 2ae3763).

Milestone 4 evidence: see submission_evidence/MILESTONE4_RESULTS.md and submission_evidence/m4_completion/. E2 detected backlog-growth saturation at 2x, satisfying the stated stop-at-saturation condition; the 3x phase was not executed. E6-B completed 100 competing-edit tests; Annex C D1 completed 20 ACK-then-kill cycles; the scaling model and measured optimization are documented. Historical global phantom verification remains unproven because complete sent logs are unavailable. The supervised assessment is separate and must be confirmed with the lecturer.

For the current deployment, use: docker compose -f compose.yaml up -d
