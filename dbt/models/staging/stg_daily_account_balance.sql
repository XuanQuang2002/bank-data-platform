select
    event_date,
    account_id,
    tx_count,
    debit_total,
    credit_total,
    closing_balance
from {{ source("gold", "daily_account_balance") }}