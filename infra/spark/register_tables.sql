-- Register the lakehouse Delta tables by name in Hive Metastore.
-- Safe to re-run: "if not exists" everywhere. No data is copied; each table points at its existing Delta log.
create database if not exists bronze;
create database if not exists silver;
create database if not exists gold;

create table if not exists bronze.account_events
using delta location 's3a://lakehouse/bronze/account_events';

create table if not exists silver.transactions
using delta location 's3a://lakehouse/silver/transactions';

create table if not exists gold.daily_account_balance
using delta location 's3a://lakehouse/gold/daily_account_balance';

create table if not exists gold.account_spend_5m
using delta location 's3a://lakehouse/gold/account_spend_5m';