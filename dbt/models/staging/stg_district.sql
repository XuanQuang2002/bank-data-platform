select
    district_id,
    district_name,
    region
from {{ source("silver", "district") }}