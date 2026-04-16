{{
  config(
    materialized='incremental',
    incremental_strategy='merge'
     )
}}

WITH email_dim AS (
  SELECT
    e.emailId,
    e.emailSubject,
    e.emailName,
    e.emailFromName,
    e.generalEmailType,
    e.specificEmailType,
    e.contentSpeciality AS contentSpecialty,
    e.publicationBrand,
    e.listType
  FROM {{ source('silver', 'marketo_emails') }} e
),

activity_base AS (
  SELECT
    DATE_TRUNC('month', a.activityDate) AS monthStart,
    a.attributeId                       AS emailId,
    a.activityTypeId,
    a.leadId
  FROM {{ source('silver', 'marketo_activities') }} a
  WHERE a.attributeId IS NOT NULL
    AND a.activityTypeId IN (6,7,8,9,10,11,27)
),

monthly_metrics AS (
  SELECT
    monthStart,
    emailId,

    COUNT(CASE WHEN activityTypeId = 6 THEN 1 END)  AS sendsTotal,
    COUNT(CASE WHEN activityTypeId = 7 THEN 1 END)  AS deliveredTotal,

    COUNT(CASE WHEN activityTypeId = 10 THEN 1 END) AS opensTotal,
    COUNT(CASE WHEN activityTypeId = 11 THEN 1 END) AS clicksTotal,

    COUNT(DISTINCT CASE WHEN activityTypeId = 10 THEN leadId END) AS opensUnique,
    COUNT(DISTINCT CASE WHEN activityTypeId = 11 THEN leadId END) AS clicksUnique,

    COUNT(DISTINCT CASE WHEN activityTypeId IN (8,27) THEN leadId END) AS bouncesUnique,

    COUNT(CASE WHEN activityTypeId = 9 THEN 1 END)  AS unsubscribesTotal
  FROM activity_base
  GROUP BY monthStart, emailId
),

final AS (
  SELECT
    m.monthStart,
    m.emailId,

    e.generalEmailType,
    e.specificEmailType,
    e.contentSpecialty,
    e.publicationBrand,
    e.listType,
    e.emailSubject,
    e.emailName,
    e.emailFromName,

    m.sendsTotal,
    m.deliveredTotal,
    m.opensTotal,
    m.opensUnique,
    m.clicksTotal,
    m.clicksUnique,
    m.bouncesUnique,
    m.unsubscribesTotal,

    CASE
      WHEN m.deliveredTotal = 0
       AND (m.opensUnique > 0 OR m.clicksUnique > 0)
      THEN 1 ELSE 0
    END AS hasEngagementWithoutDelivery

  FROM monthly_metrics m
  LEFT JOIN email_dim e
    ON m.emailId = e.emailId
)

SELECT * FROM final
