select
    trans_id,
    account_id,
    date,
    type,
    amount,
    balance,
    created_at,
    event_date
from {{ source("silver", "transactions") }}
