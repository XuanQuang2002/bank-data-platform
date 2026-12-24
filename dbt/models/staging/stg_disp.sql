select
    disp_id,
    client_id,
    account_id,
    type
from {{ source("silver", "disp") }}