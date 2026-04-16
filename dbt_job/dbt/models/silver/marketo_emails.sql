{{ config(materialized='table') }}

WITH
source_data AS (
    SELECT
        CAST(email_id AS INTEGER) AS emailId,
        CAST(email_fromName AS STRING) AS emailFromName,
        CAST(email_fromEmail AS STRING) AS emailFromEmail,
        CAST(email_subject AS STRING) AS emailSubject,
        CAST(email_preHeader AS STRING) AS emailPreHeader,
        CAST(email_name AS STRING) AS emailName,
        -- operational flag: expected values like 'true'/'false' or 1/0; cast to boolean where possible
        CASE
            WHEN LOWER(CAST(email_operational AS STRING)) IN ('true') THEN TRUE
            WHEN LOWER(CAST(email_operational AS STRING)) IN ('false') THEN FALSE
            ELSE NULL
        END AS emailOperational,
        -- program identifiers
        CASE WHEN TRY_CAST(program_id AS INTEGER) IS NOT NULL THEN CAST(program_id AS INTEGER)
            ELSE NULL
        END AS programId,
        CAST(program_name AS STRING) AS programName,
        CAST(ip_group AS STRING) AS ipGroup,
        CAST(business_unit AS STRING) AS businessUnit,
        CAST(content_specialty AS STRING) AS contentSpeciality,
        CAST(specific_email_type AS STRING) AS specificEmailType,
        CAST(parent_program AS STRING) AS parentProgram,
        CAST(delivery_team AS STRING) AS deliveryTeam,
        CAST(general_email_type AS STRING) AS generalEmailType,
        CAST(publication_brand AS STRING) AS publicationBrand,
        CAST(list_type AS STRING) AS listType,
        -- client_branded can be Y/N, TRUE/FALSE, 1/0 — normalize to boolean
        CASE
            WHEN LOWER(CAST(client_branded AS STRING)) IN ('true','1','t','y','yes') THEN TRUE
            WHEN LOWER(CAST(client_branded AS STRING)) IN ('false','0','f','n','no') THEN FALSE
            ELSE NULL
        END AS clientBranded,
        -- ab_test flag: normalize to boolean
        CASE
            WHEN LOWER(CAST(ab_test AS STRING)) IN ('yes') THEN TRUE
            WHEN LOWER(CAST(ab_test AS STRING)) IN ('no') THEN FALSE
            ELSE NULL
        END AS abTest
    FROM {{ source('bronze', 'marketo_emails') }}
)

SELECT * FROM source_data;
