with snapshot as (
    select
        dbt_scd_id,
        client_id,
        birth_date,
        gender,
        district_id,
        dbt_valid_from,
        dbt_valid_to
    from {{ ref("snap_client") }}
),

versions as (
    select
        dbt_scd_id as customer_key,
        client_id,
        birth_date,
        gender,
        district_id,
        -- The first version is valid from the start of time, so older transactions still find a customer.
        case
            when dbt_valid_from = min(dbt_valid_from) over (partition by client_id)
                then timestamp '1900-01-01 00:00:00'
            else dbt_valid_from
        end as valid_from,
        dbt_valid_to as valid_to,
        dbt_valid_to is null as is_current
    from snapshot
),

district as (
    select
        district_id,
        district_name,
        region
    from {{ ref("stg_district") }}
)

select
    versions.customer_key,
    versions.client_id,
    versions.birth_date,
    versions.gender,
    versions.district_id,
    district.district_name,
    district.region,
    versions.valid_from,
    versions.valid_to,
    versions.is_current
from versions
left join district
    on versions.district_id = district.district_id