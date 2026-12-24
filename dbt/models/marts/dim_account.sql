with account as (
    select
        account_id,
        district_id,
        frequency,
        date as opened_date
    from {{ ref("stg_account") }}
),

owner as (
    select
        account_id,
        client_id as owner_client_id
    from {{ ref("stg_disp") }}
    where type = 'OWNER'
),

district as (
    select
        district_id,
        district_name,
        region
    from {{ ref("stg_district") }}
)

select
    account.account_id,
    owner.owner_client_id,
    account.district_id,
    district.district_name,
    district.region,
    account.frequency,
    account.opened_date
from account
left join owner
    on account.account_id = owner.account_id
left join district
    on account.district_id = district.district_id