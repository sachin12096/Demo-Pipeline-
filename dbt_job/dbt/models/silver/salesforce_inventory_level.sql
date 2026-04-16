{{ config(
    materialized='incremental',
    tags=['silver', 'gam', 'delivery']
) }}

SELECT
    year_num as yearNum,
    month_num as monthNum,
    inventory_category as inventoryCategory,
    inventory_level as inventoryLevel
FROM {{ source('bronze', 'salesforce_inventory_level') }}
