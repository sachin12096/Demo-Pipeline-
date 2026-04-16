{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    id='id'
  )
}}

WITH source_data AS (

    SELECT
        CAST(btemplate AS STRING) AS btemplate,
        CAST(currency AS STRING) AS currency,
        CAST(custentity_2663_payment_method AS STRING) AS custentity2663PaymentMethod,
        CAST(custentity_ss_calsync_user AS STRING) AS custentitySsCalSyncUser,
        CAST(custentity_ss_external_id AS STRING) AS custentitySsExternalId,
        CAST(defaultacctcorpcardexp AS STRING) AS defaultAcctCorpCardExp,
        CAST(defaultexpensereportcurrency AS STRING) AS defaultExpenseReportCurrency,
        CAST(email AS STRING) AS email,
        CAST(entityid AS STRING) AS entityId,
        CAST(firstname AS STRING) AS firstName,
        CAST(lastname AS STRING) AS lastName,
        CAST(initials AS STRING) AS initials,
        CAST(gender AS STRING) AS gender,
        CAST(links AS STRING) AS links,
        CAST(subsidiary AS STRING) AS subsidiary,
        CAST(workcalendar AS STRING) AS workCalendar,
        CAST(id AS STRING) AS id,

        {{ to_float('purchaseorderlimit') }} AS purchaseOrderLimit,

        CASE WHEN LOWER(TRIM(CAST(custentity_ss_export_failed AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(custentity_ss_export_failed AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS custentitySsExportFailed,

        CASE WHEN LOWER(TRIM(CAST(custentity_ss_export_success AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(custentity_ss_export_success AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS custentitySsExportSuccess,

        CASE WHEN LOWER(TRIM(CAST(custentity_ss_calsync_user AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(custentity_ss_calsync_user AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS custentitySsCalSyncUserFlag,

        CASE WHEN LOWER(TRIM(CAST(custentity_2663_payment_method AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(custentity_2663_payment_method AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS custentity2663PaymentMethodFlag,

        CASE WHEN LOWER(TRIM(CAST(giveaccess AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(giveaccess AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS giveAccess,

        CASE WHEN LOWER(TRIM(CAST(i9verified AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(i9verified AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS i9Verified,

        CASE WHEN LOWER(TRIM(CAST(isinactive AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(isinactive AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS isInactive,

        CASE WHEN LOWER(TRIM(CAST(issalesrep AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(issalesrep AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS isSalesRep,

        CASE WHEN LOWER(TRIM(CAST(issupportrep AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(issupportrep AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS isSupportRep,

        CASE WHEN LOWER(TRIM(CAST(hiredate AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
        WHEN LOWER(TRIM(CAST(hiredate AS STRING))) IN ('false','f','0','n','no') THEN FALSE
        ELSE NULL END  AS hireDateFlag,

        {{ convert_yyyymmddhhmmss('datecreated') }} AS dateCreated,
        {{ convert_yyyymmddhhmmss('hiredate') }} AS hireDate,
        {{ convert_yyyymmddhhmmss('lastmodifieddate') }} AS lastModifiedDate

    FROM {{ source('bronze', 'netsuite_employee') }}

)

SELECT * FROM source_data


{% if is_incremental() %}
    WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}