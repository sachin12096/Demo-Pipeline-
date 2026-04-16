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
    SELECT * FROM {{ source('silver', 'marketo_activities') }}
),
opportunity AS (
    SELECT * FROM {{ source('silver', 'salesforce_opportunity') }}
),
opportunity_line_item AS (
    SELECT * FROM {{ source('silver', 'salesforce_opportunity_line_item') }}
),
advertiser AS (
    SELECT * FROM {{ source('silver', 'salesforce_account') }}
),
marketo_salesforce_mapping AS (
    SELECT * FROM {{ source('silver', 'salesforce_marketo_mapping') }}
),
send_dates AS (
    SELECT
        attributeId,
        CAST(MIN(activityDate) AS DATE) AS emailSendDate
    FROM activities
    GROUP BY attributeId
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
activity_agg AS (
    SELECT
        attributeId AS emailId,
        emailSendDate,
        SUM(CASE WHEN activityType = 'Send Email' THEN 1 ELSE 0 END) AS totalSent,
        SUM(CASE WHEN activityType = 'Email Delivered' THEN 1 ELSE 0 END) AS totalDelivered,
        SUM(CASE WHEN activityType = 'Email Bounced' THEN 1 ELSE 0 END) AS totalBounced,
        SUM(CASE WHEN activityType = 'Unsubscribe Email' THEN 1 ELSE 0 END) AS totalUnsubscribed,
        SUM(CASE WHEN activityType = 'Open Email' THEN 1 ELSE 0 END) AS totalOpened,
        SUM(CASE WHEN activityType = 'Click Email' THEN 1 ELSE 0 END) AS totalClicked,
        SUM(CASE WHEN activityType = 'Email Bounced Soft' THEN 1 ELSE 0 END) AS totalBouncedSoft,
        SUM(CASE WHEN activityType = 'Delete Lead' THEN 1 ELSE 0 END) AS totalDeleted
    FROM activities_with_send_dates
    GROUP BY attributeId, emailSendDate
),
activity_with_line_item_revenue AS (
    SELECT
        a.*,
        COALESCE(oli.totalPrice, 0) AS revenue,
        ad.name AS advertiserName
    FROM activity_agg AS a
    LEFT JOIN marketo_salesforce_mapping AS m
        ON a.emailId = m.marketoEmailId
    LEFT JOIN opportunity_line_item AS oli
        ON m.opportunityLineItemId = oli.id
    LEFT JOIN opportunity AS o
        ON oli.opportunityId = o.id
    LEFT JOIN advertiser AS ad
        ON o.advertiserC = ad.id
),
aggregated AS (
    SELECT
        a.emailSendDate,
        a.advertiserName,
        e.ipGroup,
        CASE WHEN e.generalEmailType IS NULL OR e.generalEmailType = '' THEN 'Unclassified' ELSE e.generalEmailType END AS generalEmailType,
        CASE WHEN e.specificEmailType IS NULL OR e.specificEmailType = '' THEN 'Unclassified' ELSE e.specificEmailType END AS specificEmailType,
        e.contentSpeciality,
        e.publicationBrand,
        e.emailFromName,
        e.businessUnit,
        e.parentProgram,
        e.deliveryTeam,
        e.listType,
        e.clientBranded,
        e.abTest,
        SUM(a.totalSent) AS totalSent,
        SUM(a.totalDelivered) AS totalDelivered,
        SUM(a.totalBounced) AS totalBounced,
        SUM(a.totalUnsubscribed) AS totalUnsubscribed,
        SUM(a.totalOpened) AS totalOpened,
        SUM(a.totalClicked) AS totalClicked,
        SUM(a.totalBouncedSoft) AS totalBouncedSoft,
        SUM(a.totalDeleted) AS totalDeleted,
        SUM(a.revenue) AS totalRevenue
    FROM activity_with_line_item_revenue AS a
    INNER JOIN emails AS e
        ON a.emailId = e.emailId
    GROUP BY a.emailSendDate,
        e.ipGroup,
        a.advertiserName,
        e.generalEmailType,
        e.specificEmailType,
        e.contentSpeciality,
        e.publicationBrand,
        e.emailFromName,
        e.businessUnit,
        e.parentProgram,
        e.deliveryTeam,
        e.listType,
        e.clientBranded,
        e.abTest
)

SELECT * FROM aggregated
