with balance as (
    select
        event_date,
        account_id,
        tx_count,
        debit_total,
        credit_total,
        closing_balance
    from {{ ref("stg_daily_account_balance") }}
),

account as (
    select
        account_id,
        owner_client_id,
        district_name,
        region
    from {{ ref("dim_account") }}
)

select
    balance.event_date,
    balance.account_id,
    account.owner_client_id,
    account.district_name,
    account.region,
    balance.tx_count,
    balance.debit_total,
    balance.credit_total,
    balance.closing_balance
from balance
left join account
    on balance.account_id = account.account_id