{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    id='id'
  )
}}

WITH source_data AS (

    SELECT
        CAST(id AS STRING) AS id,
        CAST(company AS STRING) AS company,
        CAST(defaultbillingaddress AS STRING) AS defaultBillingAddress,
        CAST(defaultshippingaddress AS STRING) AS defaultShippingAddress,
        CAST(duplicate AS STRING) AS duplicate,
        CAST(email AS STRING) AS email,
        LOWER(TRIM(CAST(emailpreference AS STRING))) AS emailPreference,
        CAST(entityid AS STRING) AS entityId,
        CAST(entitytitle AS STRING) AS entityTitle,
        CAST(firstname AS STRING) AS firstName,
        CAST(fullname AS STRING) AS fullName,
        CAST(lastname AS STRING) AS lastName,
        CAST(links AS STRING) AS links,
        CAST(phone AS STRING) AS phone,
        CAST(title AS STRING) AS title,
        CASE WHEN LOWER(TRIM(CAST(custentity_ss_export_failed AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custentity_ss_export_failed AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS  custentitySsExportFailed,

        CASE WHEN LOWER(TRIM(CAST(custentity_ss_export_success AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custentity_ss_export_success AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS  custentitySsExportSuccess,

        CASE WHEN LOWER(TRIM(CAST(isinactive AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isinactive AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS  isInactive,

        CASE WHEN LOWER(TRIM(CAST(isprivate AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isprivate AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS  isPrivate,

        CASE WHEN LOWER(TRIM(CAST(loginaccess AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(loginaccess AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS  loginAccess,

        {{ convert_yyyymmddhhmmss('datecreated') }} AS dateCreated,
        {{ convert_yyyymmddhhmmss('lastmodifieddate') }}  AS lastModifiedDate

    FROM {{ source('bronze', 'netsuite_contact') }}
)

SELECT * FROM source_data

{% if is_incremental() %}
      WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}