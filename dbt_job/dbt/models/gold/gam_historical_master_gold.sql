{{ config(
  materialized='incremental',
  tags=['gold', 'gam', 'dashboard1']
) }}

with silver as (
  select *
  from {{ source('silver', 'gam_historical_master_silver') }}
),

mapping as (
  select *
  from {{ source('silver', 'gam_bu_publication_brand_speciality_mapping') }}

)

select
  s.*,
  m.speciality,
  m.publication,
  m.note
from silver s
left join mapping m
  on s.adUnitTopName = m.adUnit
{% if is_incremental() %}
where s.date > (select max(date) from {{ this }})
{% endif %}