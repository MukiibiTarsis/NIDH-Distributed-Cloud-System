
# Individual Contribution Declaration
## National Immunisation Data Hub (NIDH) — Milestone 3

**Student:** Tarsis Mukiibi
**Registration Number:** S24B38/004
**Institution:** Uganda Christian University
**Programme:** Bachelor of Science in Data Science and Analytics
**Course:** DSC3219 — Cloud and Distributed Computing
**Date:** 30 November 2026

## 1. Project Overview

NIDH is an individual examination prototype demonstrating
reliable ingestion and processing of synthetic immunisation
records using distributed computing technologies.

The project uses FastAPI, RabbitMQ, YugabyteDB, PostgreSQL,
Redis, Python and Docker Compose.

## 2. Individual Contributions

I participated in configuring, modifying, troubleshooting
and testing the NIDH prototype.

My development activities included:

- Setting up the local Docker Compose environment.
- Configuring and testing the RabbitMQ broker cluster.
- Working with the three-node YugabyteDB database.
- Testing the FastAPI ingestion and read endpoints.
- Testing vaccination validation and deduplication.
- Verifying PostgreSQL read projections.
- Integrating and testing the vaccination dashboard.
- Adding and testing basic worker monitoring.
- Modifying and validating the synthetic data generator.
- Troubleshooting startup and configuration problems.
- Preparing technical documentation and test evidence.

The project was developed from a starter scaffold with
AI-assisted implementation guidance. I do not claim that
all source code was independently authored from scratch.

## 3. Testing and Verification

I executed local commands and examined results demonstrating:

- Successful synthetic vaccination batch ingestion.
- RabbitMQ publisher acknowledgements.
- Processing outcomes including STORED, DUPLICATE and REJECTED.
- Three-node RabbitMQ cluster membership.
- Quorum availability during a single-broker outage.
- Continued batch processing while one broker was offline.
- Successful RabbitMQ broker recovery.
- YugabyteDB node-failure recovery.
- Idempotent PostgreSQL read projections.
- Role-restricted read API access using mock tokens.
- Vaccination dashboard functionality.
- Throughput, error-count, latency and queue-backlog monitoring.
- Synthetic vaccination and sensor data generation.

The tests and limitations are documented in
docs/GAPS_AND_TESTS.md.

## 4. Technical Challenges

Development and debugging involved:

- Broker publishing and acknowledgement handling.
- Database startup and volume-permission problems.
- Python syntax and indentation errors.
- Worker monitoring integration.
- Duplicate synthetic vaccination identities.
- API validation failures caused by invalid child IDs.
- Docker Compose startup reproducibility.

## 5. AI Assistance Disclosure

**AI tool:** ChatGPT by OpenAI

ChatGPT was used to:

- Explain distributed-systems concepts.
- Assist with architecture and implementation decisions.
- Generate and revise Python and Docker configuration code.
- Interpret errors and recommend debugging procedures.
- Suggest and explain verification tests.
- Draft and improve technical documentation.
- Assist with synthetic data generation.
- Prepare the project demonstration plan.

I applied and tested AI-assisted changes locally and reviewed
the resulting outputs.

The use of AI assistance does not establish independent
authorship of all generated code.

## 6. Third-Party Software

The project uses external software libraries, container
images and an existing starter scaffold.

These materials are disclosed in THIRD_PARTY.md.

## 7. Limitations

The prototype is an educational system using synthetic data.

It does not establish production readiness, comprehensive
security, or formal performance guarantees.

Limitations and outstanding work are documented in the
README and testing evidence log.

## 8. Declaration

This document distinguishes my individual development,
configuration, debugging, verification and documentation
activities from starter materials, third-party components
and AI assistance.

I am responsible for understanding and explaining the
submitted project and its technical decisions.

**Student:** Tarsis Mukiibi

**Signature:** __________________________

**Date:** 30 November 2026
