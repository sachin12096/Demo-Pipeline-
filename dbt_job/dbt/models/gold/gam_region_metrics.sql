{{ config(
    materialized='incremental',
    tags=['gold', 'gam', 'region']
) }}

WITH region AS (
    SELECT
        *
    FROM {{ source('silver', 'gam_historical_region_silver') }}
),

mapping as (
  select *
  from {{ source('silver', 'gam_bu_publication_brand_speciality_mapping') }}

)

SELECT
    r.*,
    m.speciality,
    m.publication,
    m.note
FROM region r
LEFT JOIN mapping m
  ON lower(r.adUnitName) = lower(m.adUnit)

{% if is_incremental() %}
where r.date > (select max(date) from {{ this }})
{% endif %}