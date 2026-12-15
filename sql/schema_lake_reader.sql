-- One-time setup: a read-only login for the Spark batch jobs.
-- It can read only the six reference tables, so a job can never change the source.
-- Run as the Postgres admin user; the password comes in as a psql variable, so it is not in this file.
create role lake_reader login password :'lake_reader_password';
grant usage on schema berka to lake_reader;
grant select on berka.account, berka.client, berka.disp, berka.district, berka.card, berka.loan
    to lake_reader;