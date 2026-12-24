select
    account_id,
    district_id,
    frequency,
    date
from {{ source("silver", "account") }}