{{ config(
    materialized='table',
) }}

select
    cast(Id AS STRING)       as productId,
    cast(tx_1_sales_type AS STRING)      as salesType,
    cast(tx_2_tbd AS STRING)     as engagementType,
    cast(tx_3_product_channel AS STRING)   as productChannel,
    cast(tx_4_product_name AS STRING) as productName
    
from {{ source('bronze', 'salesforce_product_mapping') }}