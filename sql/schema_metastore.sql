-- One-time setup: a separate login and database for Hive Metastore.
-- The metastore creates its own tables in here on first start (schematool).
-- Run as the Postgres admin user; the password comes in as a psql variable, so it is not in this file.
create role hive login password :'hive_password';
create database metastore owner hive;