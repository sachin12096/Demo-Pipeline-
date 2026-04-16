{{
  config(
    materialized='incremental',
    incremental_strategy='merge'
  )
}}

WITH
emails AS (
    SELECT * FROM {{ source('silver', 'marketo_emails') }}
),

activities AS (
    SELECT *
    FROM {{ source('silver', 'marketo_activities') }}
    {% if is_incremental() %}
      WHERE activityDate >= (SELECT MAX(activityDate) FROM {{ this }})
    {% endif %}
),

send_dates as (
    SELECT emailId as attributeId,
    CAST(sendDate AS DATE) AS emailSendDate
    FROM {{ ref('marketo_send_dates') }}
),

activities_with_send_dates AS (
    SELECT a.*, sd.emailSendDate,
    CASE
        WHEN activityTypeId = 6 THEN 'Send Email'
        WHEN activityTypeId = 7 THEN 'Email Delivered'
        WHEN activityTypeId = 8 THEN 'Email Bounced'
        WHEN activityTypeId = 9 THEN 'Unsubscribe Email'
        WHEN activityTypeId = 10 THEN 'Open Email'
        WHEN activityTypeId = 11 THEN 'Click Email'
        WHEN activityTypeId = 27 THEN 'Email Bounced Soft'
        WHEN activityTypeId = 37 THEN 'Delete Lead'
        ELSE 'Other'
    END AS activityType
    FROM activities a
    INNER JOIN send_dates sd
        ON a.attributeId = sd.attributeId
),
aggregated AS (
    SELECT
        a.activityDate,
        a.emailSendDate,
        e.ipGroup,
        e.generalEmailType,
        e.specificEmailType,
        e.contentSpeciality,
        e.publicationBrand,
        e.emailName,
        e.emailFromName,
        e.businessUnit,
        e.parentProgram,
        e.deliveryTeam,
        e.listType,
        e.clientBranded,
        e.abTest,
        a.link,
        SUM(CASE WHEN a.activityTypeId = 11 THEN 1 ELSE 0 END) AS Clicks -- 11: Click Email
    FROM activities_with_send_dates AS a
    INNER JOIN emails AS e
    ON a.attributeId = e.emailId
    WHERE a.link IS NOT NULL
    GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16
)

SELECT * FROM aggregated order by Clicks DESC

