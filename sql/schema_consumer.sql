
-- Owned by account_consumer. Kept out of berka so Debezium never publishes these writes.
create schema if not exists consumer;

-- One row per applied event; the primary key makes a redelivered event a no-op.
create table if not exists consumer.processed_events (
    event_id     uuid primary key,
    processed_at timestamptz not null default now()
);

create table if not exists consumer.account_totals (
    account_id  integer primary key,
    event_count integer not null,
    net_amount  numeric(14, 2) not null,
    updated_at  timestamptz not null default now()
);