with customer as (
    select
        customer_key,
        client_id,
        gender,
        birth_date,
        district_name,
        region
    from {{ ref("dim_customer") }}
    where is_current
),

account as (
    select
        account_id,
        owner_client_id
    from {{ ref("dim_account") }}
),

daily_balance as (
    select
        account_id,
        event_date,
        tx_count,
        debit_total,
        credit_total,
        closing_balance
    from {{ ref("mart_daily_balance") }}
),

account_summary as (
    select
        account_id,
        sum(tx_count) as tx_count,
        sum(debit_total) as debit_total,
        sum(credit_total) as credit_total,
        -- The closing balance of the account's latest day.
        max_by(closing_balance, event_date) as current_balance
    from daily_balance
    group by account_id
),

last_transaction as (
    select
        account_id,
        max(created_at) as last_transaction_at
    from {{ ref("fact_transaction") }}
    group by account_id
),

customer_summary as (
    select
        account.owner_client_id as client_id,
        count(*) as owned_accounts,
        sum(account_summary.tx_count) as tx_count,
        sum(account_summary.debit_total) as debit_total,
        sum(account_summary.credit_total) as credit_total,
        sum(account_summary.current_balance) as current_balance,
        max(last_transaction.last_transaction_at) as last_transaction_at
    from account
    left join account_summary
        on account.account_id = account_summary.account_id
    left join last_transaction
        on account.account_id = last_transaction.account_id
    group by account.owner_client_id
)

select
    customer.client_id,
    customer.customer_key,
    customer.gender,
    customer.birth_date,
    customer.district_name,
    customer.region,
    -- Customers who own no account (disponents only) get zeros, not nulls.
    coalesce(customer_summary.owned_accounts, 0) as owned_accounts,
    coalesce(customer_summary.tx_count, 0) as tx_count,
    coalesce(customer_summary.debit_total, 0) as debit_total,
    coalesce(customer_summary.credit_total, 0) as credit_total,
    coalesce(customer_summary.current_balance, 0) as current_balance,
    customer_summary.last_transaction_at
from customer
left join customer_summary
    on customer.client_id = customer_summary.client_id