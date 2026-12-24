-- Airflow's metadata database, in the same Postgres as the source and the Hive metastore.
create role airflow login password :'airflow_password';
create database airflow owner airflow;