-- One-time setup: a read-only login for Airflow's "day has closed" sensor.
-- It can read only berka.trans. Run as the Postgres admin user; the password comes in as a psql variable.
create role airflow_sensor login password :'airflow_sensor_password';
grant usage on schema berka to airflow_sensor;
grant select on berka.trans to airflow_sensor;