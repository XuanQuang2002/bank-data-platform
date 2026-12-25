# 0021: Airflow daily pipeline that runs the jobs with docker compose

Status: Accepted (Issue #42)

## Context

The daily batch (reference tables, silver, gold, dbt) was four commands typed by hand.
It needs a schedule, retries, a check that the day's data is complete and an alert when a run
is late. The jobs already run as `docker compose run` commands, and Compose is the only
definition of their images, mounts and secrets.

## Decision

1. Airflow 3.4.1 with LocalExecutor in Compose: `airflow-init` (`db migrate`), api-server,
   scheduler, dag-processor and triggerer, from one `x-airflow` anchor. The metadata database
   `airflow` lives in the existing Postgres with its own role.
2. The image adds the Docker CLI and Compose plugin; tasks use the Docker socket and the repo
   mounted at the same absolute path, so `docker compose run` resolves the project's mounts.
3. dbt runs in its own `dbt` service (python:3.12-slim with the pins from
   `dbt/requirements.txt`); `profiles.yml` reads the host from `DBT_HOST`.
4. DAG `daily_pipeline`: `wait_for_day >> reference_tables >> silver >> gold >> dbt_build`.
   Reference tables go first so silver's account check sees new accounts (ADR 0020).
5. Schedule `CronDataIntervalTimetable("0 0 * * *", timezone="UTC")`, `catchup=False`:
   the run for day D starts after D ends and `{{ ds }}` is D. Plain `@daily` in Airflow 3 is a
   trigger time, so `ds` would be the day that has just started.
6. `wait_for_day` is a `SqlSensor` in reschedule mode: day D has closed once a transaction
   with `created_at` on D + 1 exists. It logs in as `airflow_sensor`, which can only read
   `berka.trans`; the connection comes from `AIRFLOW_CONN_BANK_SOURCE`.
7. `retries=2`, `retry_delay=5 min`, safe because every job is idempotent.
8. Airflow 3 removed SLAs; a Deadline Alert fires 1 hour after the run is queued and calls
   `pipeline_alerts.deadline_missed` in the triggerer (kept out of the DAG file so the
   triggerer can import it).
9. A DagBag test checks import errors and task order in CI; Airflow is in
   `requirements-dev.txt`, after a scratch venv showed it resolves with dbt.

## Consequences

- Tested in throwaway prototypes first, then on the real stack: logical date 12-23 ran green;
  12-24 ran late after Docker was restarted, waited for data, was failed by hand, cleared and
  rerun to `silver 2026-12-24: 2 passed, 2 quarantined` and `PASS=53`.
- Killing the silver container gave exit code 137; the retry 5 minutes later produced the
  same output. Four runs of 12-24 left the fact at 82,140 rows.
- The deadline fired at queued time plus 1 hour, also while the DAG was paused; the callback
  writes to `logs/triggerer_callbacks/`, not to the container output.
- Pausing a DAG freezes its running runs. With `catchup=False` only the latest missed day
  runs after downtime; older days need a backfill (#43).
- The UI trigger form reads times in the browser's timezone; triggers from the CLI pass
  `+00:00` explicitly.
- The sensor checks the source, not bronze; streaming lag is seconds.
- The Docker socket gives Airflow control of the Docker VM: fine locally, replaced by
  KubernetesPodOperator in Phase 9.
- Deadline Alerts are experimental in Airflow 3.4.

## Alternatives not chosen

- The official Celery Compose file (Redis, workers, Flower): too much for one daily DAG.
- Spark and dbt installed inside the Airflow image: a second definition of every job and
  dependency clashes.
- A time-based sensor: knows the clock, not the data.
- The admin or `lake_reader` login for the sensor: more access than one `select`.
- A separate CI job for the DAG test: not needed once pip resolved Airflow and dbt together.
