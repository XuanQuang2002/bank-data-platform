{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="trans_id",
        partition_by=["event_date"],
    )
}}

with transactions as (
    select
        trans_id,
        account_id,
        date,
        type,
        amount,
        balance,
        created_at,
        event_date
    from {{ ref("stg_transactions") }}
    {% if is_incremental() and env_var("RUN_DATE", "") %}
    -- Airflow passes the day it is processing, so a backfilled day is merged again.
    where event_date >= date '{{ env_var("RUN_DATE") }}'
    {% elif is_incremental() %}
    -- Re-read the last loaded day, so rows that arrive late that day are merged, not missed.
    where event_date >= (select max(event_date) from {{ this }})
    {% endif %}
),

account as (
    select
        account_id,
        owner_client_id
    from {{ ref("dim_account") }}
),

customer as (
    select
        customer_key,
        client_id,
        valid_from,
        valid_to
    from {{ ref("dim_customer") }}
)

select
    transactions.trans_id,
    transactions.account_id,
    customer.customer_key,
    transactions.date,
    transactions.type,
    transactions.amount,
    transactions.balance,
    transactions.created_at,
    transactions.event_date
from transactions
left join account
    on transactions.account_id = account.account_id
-- The customer version that was valid when the transaction happened (SCD2 point-in-time join).
left join customer
    on account.owner_client_id = customer.client_id
    and transactions.created_at >= customer.valid_from
    and (customer.valid_to is null or transactions.created_at < customer.valid_to)