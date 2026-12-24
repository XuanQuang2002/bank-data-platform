select
    client_id,
    birth_date,
    gender,
    district_id
from {{ source("silver", "client") }}