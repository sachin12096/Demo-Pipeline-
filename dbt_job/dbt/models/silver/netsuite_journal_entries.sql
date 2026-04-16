{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

SELECT
    'UNASSIGNED' AS customerId,
    'UNASSIGNED' AS customerName,
    journals.id AS id,
    journals.links AS links,
    CAST(journals.total AS FLOAT) AS total,
    {{ convert_mdy_slash('journals.trandate') }} AS tranDate,
    journals.tranid AS tranId,
    journals.type AS type,
    journals.type_name AS typeName,
    journals.memo AS memo
FROM {{ source('bronze', 'netsuite_journal_entries') }} journals

{% if is_incremental() %}
WHERE {{ convert_mdy_slash('journals.trandate') }} >= (
    SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
    FROM {{ this }}
)
{% endif %}