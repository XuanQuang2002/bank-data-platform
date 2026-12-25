# Real-time Banking Data Platform

[![CI](https://github.com/XuanQuang2002/bank-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/XuanQuang2002/bank-data-platform/actions/workflows/ci.yml)

CDC, streaming and a lakehouse warehouse for a retail bank, built with Postgres, Kafka,
Spark, dbt and Airflow.

**Status:** Phase 7 of 9 complete (core banking data, a transaction API, CDC to Kafka with a crash-safe consumer, Spark Structured Streaming into a Delta lakehouse, idempotent batch jobs from bronze to silver and gold with tables in Hive Metastore, a dbt star schema with SCD2 customers, an incremental fact and marts, quality checks with a quarantine table, and an Airflow DAG with a data sensor, retries, a deadline alert and one-command backfill). Updated weekly.

## The story

A retail bank needs two things from its transaction data:

1. **Real-time monitoring:** spot unusual spending (velocity rules) within seconds.
2. **A trusted warehouse:** Customer 360, daily balances and risk reporting, served through APIs.

This project builds both on public data (the Berka Czech bank dataset), with the practices
a production team expects: idempotent jobs, automated tests, CI and documented decisions.

## Architecture

```mermaid
flowchart LR
    replay[Replayer] --> pg[(Postgres)]
    api[Transaction API] --> pg
    pg -->|Debezium CDC| kafka[Kafka]
    kafka --> consumer[Account consumer]
    kafka --> spark[Spark Streaming]
    spark --> lake[(SeaweedFS lakehouse<br/>bronze / silver / gold)]
    lake <--> batch[Spark batch<br/>silver + gold]
    hms[(Hive Metastore)] --- lake
    lake --> dbt[dbt warehouse<br/>star schema + marts]
    dbt -.-> serve[API + Grafana]
    airflow[Airflow<br/>daily DAG + backfill] --> batch
    airflow --> dbt
```

Solid lines are built; dashed lines are planned.

## Pipeline in detail (Phase 3)

```mermaid
flowchart LR
    subgraph writers["Writers"]
        api["Transaction API<br/>POST /transfers"]
        replay["Replayer<br/>~100 tx/s"]
    end

    subgraph pg["Postgres: one transaction per write"]
        trans[("berka.trans")]
        outbox[("berka.outbox<br/>key = account_id")]
        idem[("berka.idempotency_keys")]
        wal[["WAL<br/>logical replication"]]
    end

    subgraph connect["Kafka Connect"]
        dbz["Debezium Postgres connector"]
        router["Outbox Event Router"]
        avro["Avro converter"]
    end

    sr[("Schema Registry")]

    subgraph kafka["Kafka (KRaft)"]
        topic["outbox.event.account<br/>3 partitions, key = account_id"]
        dlq["outbox.event.account.dlq"]
    end

    subgraph consumer["Account consumer"]
        poll["poll message"]
        check{"valid?"}
        dbtx["one DB transaction:<br/>record event id + update totals"]
        commit["commit Kafka offset"]
    end

    totals[("consumer.account_totals<br/>+ consumer.processed_events")]

    api --> trans
    api --> outbox
    api --> idem
    replay --> trans
    replay --> outbox
    outbox --> wal
    wal --> dbz
    dbz --> router
    router --> avro
    avro -->|register schema| sr
    avro --> topic
    topic --> poll
    poll --> check
    check -->|yes| dbtx
    check -->|no| dlq
    dbtx --> totals
    dbtx --> commit
    dlq --> commit
```

All of it is built and tested (Sprint 3).

1. **Write:** the API and the replayer write the `trans` rows and their outbox
   events in one Postgres transaction, so an event exists exactly when its transaction committed.
2. **Capture:** Debezium reads committed outbox rows from the write-ahead log. Nothing polls the table.
3. **Route and encode:** the Outbox Event Router turns each row into a Kafka message keyed by
   `account_id`, so each account's events stay in order on one partition; the value is Avro,
   with its schema stored in Schema Registry.
4. **Consume once in effect:** Kafka delivers at least once. The consumer records each event id
   with a primary key in the same transaction as the totals update, so a redelivered message
   changes nothing, and it commits the Kafka offset only after the database commit.
5. **Isolate bad data:** a message that cannot be processed goes to the dead-letter topic,
   and the consumer moves on.
6. **Survive crashes:** a test SIGKILLs the consumer mid-stream during 1,000 transfers;
   after the restart every one of the 2,000 events is counted exactly once
   ([write-up](docs/consumer-crash-test.md)).

## Tech stack

| Area              | Tools                                          | Status      |
| ----------------- | ---------------------------------------------- | ----------- |
| Languages         | Python 3.12, SQL, Scala                        | ✅ In use   |
| Source database   | Postgres 16                                    | ✅ In use   |
| Transaction API   | FastAPI, Pydantic                              | ✅ In use   |
| Testing           | pytest, Testcontainers                         | ✅ In use   |
| CDC and messaging | Debezium, Kafka (KRaft), Schema Registry, Avro | ✅ In use   |
| Processing        | Spark batch and Structured Streaming           | ✅ In use   |
| Lakehouse         | SeaweedFS (S3), Delta Lake, Hive Metastore     | ✅ In use   |
| Modeling          | dbt (star schema, SCD2, incremental models)    | ✅ In use   |
| Orchestration     | Airflow 3 (sensor, retries, deadline, backfill) | ✅ In use   |
| Data quality      | Silver checks + quarantine table, dbt tests    | ✅ In use   |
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
- **No dual writes, real CDC:** every write puts its event in an outbox table in the same
  transaction; Debezium reads it from the WAL and publishes Avro to Kafka, keyed by
  `account_id`, with the schema in Schema Registry.
- **Exactly-once in effect:** the consumer records each event id in the same transaction as
  the totals update and commits offsets only afterwards. Rewinding the group to replay all
  106,132 events left the totals unchanged, and a SIGKILL mid-stream lost and duplicated nothing.
- **Poison messages don't stop the pipeline:** unprocessable messages go to a dead-letter
  topic with the error in a header; outages crash and retry instead.
- **Indexed reads:** an account's latest transactions come back in 0.015 ms instead of 25 ms
  on 2.1M rows, thanks to an index that matches both the filter and the sort.
- **Exactly-once into the lakehouse:** a Scala Structured Streaming job copies every Kafka
  message to a bronze Delta table on SeaweedFS (127k messages in 4.6 s). After a SIGKILL of
  both streaming jobs, bronze had exactly one row per Kafka offset, with no gap
  ([write-up](docs/streaming-restart-test.md)).
- **Event time, not arrival time:** spend per account in 5-minute windows with a 10-minute
  watermark, written once per window in append mode. A live back-dated event 5 minutes old
  was counted; one 30 minutes old was dropped from the aggregate but kept in bronze
  ([ADR 0011](docs/adr/0011-windowed-spend-watermark-append.md)).
- **Batch jobs that are safe to re-run:** silver uses an insert-only MERGE on `trans_id`, gold
  recomputes a day and replaces only that partition (`replaceWhere`). Re-running both for one
  day: silver made no new commit, and gold's new version differed by 0 rows (68,138
  transactions, 1,166 accounts) ([write-up](docs/batch-rerun-test.md),
  [ADR 0013](docs/adr/0013-merge-for-silver-replacewhere-for-gold.md)).
- **Tables by name, versions checked:** bronze, silver and gold are registered in Hive Metastore
  4.1.0 and survive a full restart. Spark's built-in Hive client failed against Hive 4, found in
  a prototype, so Spark loads the matching 4.1.0 client
  ([ADR 0012](docs/adr/0012-hive-metastore-4-1-with-matching-client.md)).
- **Warehouse with history:** dbt on the Spark Thrift Server builds a star schema
  (`fact_transaction`, `dim_customer`, `dim_account`, `dim_date`) and marts for daily balances and
  Customer 360, with 53 nodes and tests passing. `dim_customer` is SCD2 through a dbt snapshot:
  when a client moved district, the old version closed and a new one opened, and each
  transaction keeps the version valid when it happened
  ([ADR 0017](docs/adr/0017-scd2-customers-with-dbt-check-snapshot.md)). A second `dbt build`
  changed 0 rows in all 7 tables ([ADR 0018](docs/adr/0018-incremental-fact-and-marts-on-gold.md)).
- **A week of history through the real path:** a simulated clock (`--days 7`) put 2,000
  transactions on each of 7 past days through the outbox, Debezium, Kafka and bronze; the fact
  grew from 68,138 to 82,138 rows with an incremental MERGE
  ([ADR 0019](docs/adr/0019-backdated-replay-with-a-simulated-clock.md)).
- **Bad rows quarantined, not lost:** the silver job checks every row (known account, type,
  positive amount) and writes failures with their reasons to `silver.transactions_quarantine`;
  a late-arriving account heals on the next re-run of the day
  ([ADR 0020](docs/adr/0020-silver-quality-checks-and-quarantine.md)).
- **One-command backfill:** an Airflow DAG waits until the day has closed in the source, then
  runs reference tables, silver, gold and dbt, with retries and a deadline alert. Backfilling a
  week took 12.5 min; running it again changed 0 rows. A killed Spark job was retried and gave
  identical output ([write-up](docs/backfill-test.md),
  [ADR 0021](docs/adr/0021-airflow-daily-pipeline-with-compose-tasks.md),
  [ADR 0022](docs/adr/0022-backfill-with-airflow-and-a-run-date-lookback.md)).
- **CI on every push:** ruff lint and format, Scala tests with sbt, unit tests and integration tests against a throwaway Postgres and Kafka (Testcontainers) in GitHub Actions.
- **Incidents caused on purpose and fixed:** a Debezium slot silently holding 208 MB of WAL
  while the outbox was quiet, reproduced, diagnosed from the logs and fixed with a
  heartbeat table ([incident 0001](docs/incidents/0001-debezium-slot-wal-retention.md)).

Details: [docs/benchmarks.md](docs/benchmarks.md) · design decisions in [docs/adr/](docs/adr/)

## How the work is run

- User stories with acceptance criteria, planned in 1-week sprints on GitHub Projects.
- Small, single-purpose commits linked to their issue.
- Source data documented in [docs/data-dictionary/berka.md](docs/data-dictionary/berka.md).

## Quick start

Requirements: Docker, Python 3.12, Java 21 and sbt (for the Spark job).

```bash
git clone https://github.com/XuanQuang2002/bank-data-platform.git
cd bank-data-platform
cp .env.example .env                 # then set your own password and S3 keys
(cd streaming/spark-scala && sbt assembly)   # builds the jar the Spark jobs run
docker compose up -d

python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt

# Download Berka into data/raw/ (see docs/data-dictionary/berka.md)
set -a; source .env; set +a
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/schema_berka.sql
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/schema_consumer.sql
docker compose exec -T -e HIVE_DB_PASSWORD postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v hive_password="$HIVE_DB_PASSWORD"' < sql/schema_metastore.sql
docker compose exec -T -e LAKE_READER_PASSWORD postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v lake_reader_password="$LAKE_READER_PASSWORD"' < sql/schema_lake_reader.sql
docker compose exec -T -e AIRFLOW_DB_PASSWORD postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v airflow_password="$AIRFLOW_DB_PASSWORD"' < sql/schema_airflow.sql
docker compose exec -T -e AIRFLOW_SENSOR_PASSWORD postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v airflow_sensor_password="$AIRFLOW_SENSOR_PASSWORD"' < sql/schema_airflow_sensor.sql
docker compose up -d # again: Airflow starts once its database exists (UI on :8080)
curl -X PUT -H "Content-Type: application/json" localhost:8083/connectors/outbox-connector/config -d @infra/debezium/outbox-connector.json
docker compose exec seaweedfs sh -c 'echo "s3.bucket.create -name lakehouse" | weed shell'
PYTHONPATH=src python -m replay.load_berka
PYTHONPATH=src python -m replay.replay_trans --rate 100
# After ~20 minutes of replay (bronze and the spend windows have data), build today's silver and gold,
# then register the lakehouse tables by name:
docker compose run --rm spark-batch /opt/spark/bin/spark-submit --master 'local[*]' --driver-memory 1g --class bank.batch.SilverTransactions /opt/jobs/streaming.jar --date $(date -u +%F)
docker compose run --rm spark-batch /opt/spark/bin/spark-submit --master 'local[*]' --driver-memory 1g /opt/batch/gold_daily_balance.py --date $(date -u +%F)
docker compose run --rm spark-batch /opt/spark/bin/spark-submit --master 'local[*]' --driver-memory 1g /opt/batch/reference_tables.py
docker compose run --rm spark-batch /opt/spark/bin/spark-sql --master 'local[*]' -e "$(cat infra/spark/register_tables.sql)"
(cd dbt && dbt build)   # star schema and marts in the analytics schema
# Optional, a week of history: replay over the 7 days before today, then backfill those days with Airflow
PYTHONPATH=src python -m replay.replay_trans --days 7 --rows-per-day 2000
docker compose exec airflow-scheduler airflow dags unpause daily_pipeline
docker compose exec airflow-scheduler airflow backfill create --dag-id daily_pipeline --from-date $(date -u -v-7d +%F) --to-date $(date -u -v-1d +%F) --reprocess-behavior completed --max-active-runs 1
curl localhost:8000/health
pytest
```

## Roadmap

- [x] Phase 0: Foundation (repo, Docker Compose, CI)
- [x] Phase 1: Core banking data and transaction replayer
- [x] Phase 2: Transaction API (idempotency keys, outbox pattern)
- [x] Phase 3: CDC with Debezium and Kafka
- [x] Phase 4: Spark Structured Streaming with watermarks
- [x] Phase 5: Lakehouse and batch ELT (bronze, silver, gold)
- [x] Phase 6: dbt warehouse (star schema, SCD2, marts)
- [x] Phase 7: Data quality and Airflow orchestration (one-command backfill)
- [ ] Phase 8: Performance tuning on 50-100M rows
- [ ] Phase 9: Kubernetes, Helm, Terraform, Grafana

## Data

[Berka (PKDD'99)](docs/data-dictionary/berka.md): public, anonymised data from a Czech bank,
1993-1998. No real customer data is used, and raw files are never committed.
