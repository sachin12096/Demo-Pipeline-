{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    id='id'
  )
}}

WITH source_data AS (

    SELECT
        -- identifiers
        CAST(Id AS STRING) AS id,
        CAST(Name AS STRING) AS name,
        CAST(DeveloperName AS STRING) AS developerName,
        CAST(NamespacePrefix AS STRING) AS namespacePrefix,
        CAST(Description AS STRING) AS description,
        CAST(BusinessProcessId AS STRING) AS businessProcessId,
        CAST(SobjectType AS STRING) AS sobjectType,

        CASE
            WHEN LOWER(CAST(IsActive AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsActive AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isActive,

        CAST(CreatedById AS STRING) AS createdById,
        {{ convert_yyyymmddhhmmss('CreatedDate') }} AS createdDate,
        CAST(LastModifiedById AS STRING) AS lastModifiedById,
        {{ convert_yyyymmddhhmmss('LastModifiedDate') }} AS lastModifiedDate,
        {{ convert_yyyymmddhhmmss('SystemModstamp') }} AS systemModstamp

    FROM {{ source('bronze', 'salesforce_record_type') }}
)

SELECT * FROM source_data

{% if is_incremental() %}
      WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}