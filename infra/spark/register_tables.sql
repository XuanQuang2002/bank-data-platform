-- Register the lakehouse Delta tables by name in Hive Metastore.
-- Safe to re-run: "if not exists" everywhere. No data is copied; each table points at its existing Delta log.
create database if not exists bronze;
create database if not exists silver;
create database if not exists gold;

create table if not exists bronze.account_events
using delta location 's3a://lakehouse/bronze/account_events';

create table if not exists silver.transactions
using delta location 's3a://lakehouse/silver/transactions';

create table if not exists silver.transactions_quarantine
using delta location 's3a://lakehouse/silver/transactions_quarantine';

create table if not exists gold.daily_account_balance
using delta location 's3a://lakehouse/gold/daily_account_balance';

create table if not exists gold.account_spend_5m
using delta location 's3a://lakehouse/gold/account_spend_5m';

create table if not exists silver.account
using delta location 's3a://lakehouse/silver/account';

create table if not exists silver.client
using delta location 's3a://lakehouse/silver/client';

create table if not exists silver.disp
using delta location 's3a://lakehouse/silver/disp';

create table if not exists silver.district
using delta location 's3a://lakehouse/silver/district';

create table if not exists silver.card
using delta location 's3a://lakehouse/silver/card';

create table if not exists silver.loan
using delta location 's3a://lakehouse/silver/loan';

create table if not exists bronze.paysim
using delta location 's3a://lakehouse/bronze/paysim';

create table if not exists silver.paysim_merchant
using delta location 's3a://lakehouse/silver/paysim_merchant';

create table if not exists gold.paysim_account_daily
using delta location 's3a://lakehouse/gold/paysim_account_daily';
