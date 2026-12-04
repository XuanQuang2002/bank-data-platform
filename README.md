# Real-time Banking Data Platform

[![CI](https://github.com/XuanQuang2002/bank-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/XuanQuang2002/bank-data-platform/actions/workflows/ci.yml)

CDC, streaming and a lakehouse warehouse for a retail bank, built with Postgres, Kafka,
Spark, dbt and Airflow.

**Status:** Phase 2 of 9 complete (core banking data, a live transaction feed and a transaction API). Updated weekly.

## The story

A retail bank needs two things from its transaction data:

1. **Real-time monitoring:** spot unusual spending (velocity and fraud rules) within seconds.
2. **A trusted warehouse:** Customer 360, daily balances and risk reporting, served through APIs.

This project builds both on public data (the Berka Czech bank dataset), with the practices
a production team expects: idempotent jobs, automated tests, CI and documented decisions.

## Architecture

```mermaid
flowchart LR
    replay[Replayer] --> pg[(Postgres)]
    api[Transaction API] --> pg
    pg -.->|Debezium CDC| kafka[Kafka]
    kafka -.-> spark[Spark Streaming]
    spark -.-> lake[(MinIO lakehouse<br/>bronze / silver / gold)]
    lake -.-> dbt[dbt warehouse]
    dbt -.-> serve[API + Grafana]
    airflow[Airflow] -.-> dbt
```

Solid lines are built; dashed lines are planned.

## Tech stack

| Area              | Tools                                          | Status      |
| ----------------- | ---------------------------------------------- | ----------- |
| Languages         | Python 3.12, SQL, Scala                        | Python, SQL |
| Source database   | Postgres 16                                    | ✅ In use   |
| Transaction API   | FastAPI, Pydantic                              | ✅ In use   |
| Testing           | pytest, Testcontainers                         | ✅ In use   |
| CDC and messaging | Debezium, Kafka (KRaft), Schema Registry, Avro | Planned     |
| Processing        | Spark batch and Structured Streaming           | Planned     |
| Lakehouse         | MinIO, Delta Lake or Iceberg, Hive Metastore   | Planned     |
| Modeling          | dbt (star schema, SCD2, incremental models)    | Planned     |
| Orchestration     | Airflow                                        | Planned     |
| Platform and CI   | Docker Compose, GitHub Actions                 | ✅ In use   |
| Platform (later)  | Kubernetes (kind), Helm, Terraform             | Planned     |

## Highlights so far

- **Fast, idempotent load:** the full Berka dataset (1,079,680 rows, 8 tables) loads in
  7 s (~154k rows/s) with TRUNCATE + COPY in one transaction. Re-running gives identical results.
- **Live transaction feed:** 1990s transactions are replayed as new events at a configurable
  rate: a steady 100 tx/s by default, up to ~2,970 tx/s with one commit per row.
  Schedule-based pacing prevents clock drift.
- **PII protection:** client birth numbers are masked in every error message.
- **Safe money transfers:** `POST /transfers` writes the debit and credit in one database
  transaction, with row locks taken in a fixed order so concurrent transfers cannot overspend
  or deadlock.
- **Retries never double-charge:** a required `Idempotency-Key` header makes a retried
  request return the original response without posting again, and a test proves it.
- **No dual writes:** every transfer writes its events to an outbox table in the same
  transaction, ready for Debezium to publish to Kafka.
- **Indexed reads:** an account's latest transactions come back in 0.015 ms instead of 25 ms
  on 2.1M rows, thanks to an index that matches both the filter and the sort.
- **CI on every push:** ruff lint and format, unit tests and integration tests against a
  throwaway Postgres (Testcontainers) in GitHub Actions.

Details: [docs/benchmarks.md](docs/benchmarks.md) · design decisions in [docs/adr/](docs/adr/)

## How the work is run

- User stories with acceptance criteria, planned in 1-week sprints on GitHub Projects.
- Small, single-purpose commits linked to their issue.
- Source data documented in [docs/data-dictionary/berka.md](docs/data-dictionary/berka.md).

## Quick start

Requirements: Docker and Python 3.12.

```bash
git clone https://github.com/XuanQuang2002/bank-data-platform.git
cd bank-data-platform
cp .env.example .env                 # then set your own password
docker compose up -d

python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt

# Download Berka into data/raw/ (see docs/data-dictionary/berka.md)
set -a; source .env; set +a
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/schema.sql
PYTHONPATH=src python -m replay.load_berka
PYTHONPATH=src python -m replay.replay_trans --rate 100
curl localhost:8000/health
pytest
```

## Roadmap

- [x] Phase 0: Foundation (repo, Docker Compose, CI)
- [x] Phase 1: Core banking data and transaction replayer
- [x] Phase 2: Transaction API (idempotency keys, outbox pattern)
- [ ] Phase 3: CDC with Debezium and Kafka
- [ ] Phase 4: Spark Structured Streaming with watermarks
- [ ] Phase 5: Lakehouse and batch ELT (bronze, silver, gold)
- [ ] Phase 6: dbt warehouse, Airflow orchestration, data quality
- [ ] Phase 7: Fraud rules with Flink (optional)
- [ ] Phase 8: Performance tuning on 50-100M rows
- [ ] Phase 9: Kubernetes, Helm, Terraform, Grafana

## Data

[Berka (PKDD'99)](docs/data-dictionary/berka.md): public, anonymised data from a Czech bank,
1993-1998. No real customer data is used, and raw files are never committed.
