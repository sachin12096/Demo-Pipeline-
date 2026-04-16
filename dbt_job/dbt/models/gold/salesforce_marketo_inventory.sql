{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['emailId', 'emailSendDate', 'opportunityLineItemId']
) }}

WITH email_daily_activity AS (

    SELECT
        a.attributeId AS emailId,
        CAST(a.activityDate AS DATE) AS emailSendDate,

        SUM(CASE WHEN a.activityTypeId = 6  THEN 1 ELSE 0 END) AS sent

    FROM {{ source('silver', 'marketo_activities') }} a
    GROUP BY
        a.attributeId,
        CAST(a.activityDate AS DATE)
),

email_with_line_item AS (
    SELECT
        e.emailId,
        e.emailSendDate,
        e.sent,
        m.opportunityLineItemId
    FROM email_daily_activity e
    LEFT JOIN {{ source('silver', 'salesforce_marketo_mapping') }} m
        ON e.emailId = m.marketoEmailId
),

sfProduct AS (
    SELECT DISTINCT * FROM {{ source('silver', 'salesforce_product_mapping') }}
),

advertisers AS (
    SELECT DISTINCT * FROM {{ source('silver', 'salesforce_advertisers') }}
),

sfOli AS (
    SELECT
        DISTINCT
            id                  AS opportunityLineItemId,
            opportunityId,
            product2Id          AS productId,
            totalPrice,
            opportunityProductSalesChannelC as salesChannelId
    FROM {{ source('silver', 'salesforce_opportunity_line_item') }}
),

salesChannel AS (
    SELECT
        id AS salesChannelId,
        name AS salesChannelName,
        salesChannelSpeciality,
        salesChannelSalesTeam,
        doesThisScHaveAPrintPublication

    FROM {{ source('silver', 'salesforce_sales_channel') }}
),

sfOpp AS (
    SELECT
        DISTINCT
            id                          AS opportunityId,
            advertiserC                 AS advertiserAccountId
    FROM {{ source('silver', 'salesforce_opportunity') }}
),

final AS (
    SELECT
        e.emailId,
        e.emailSendDate,
        DATE_TRUNC('month', e.emailSendDate) AS emailMonth,

        e.opportunityLineItemId,
        oli.totalPrice AS contractedRevenue,

        p.engagementType,
        p.productChannel,
        p.productName,
        p.salesType,

        opp.advertiserAccountId,
        adv.advertiserName,

        sc.salesChannelName,
        sc.salesChannelSpeciality,
        sc.salesChannelSalesTeam,
        sc.doesThisScHaveAPrintPublication,

        CASE WHEN e.sent > 0 THEN 1 ELSE 0 END AS deployment
    FROM email_with_line_item e
    LEFT JOIN sfOli oli
        ON e.opportunityLineItemId = oli.opportunityLineItemId
    LEFT JOIN sfOpp opp
        ON opp.opportunityId = oli.opportunityId
    LEFT JOIN sfProduct p
        ON oli.productId = p.productId
    LEFT JOIN advertisers adv
        ON opp.advertiserAccountId = adv.advertiserAccountId
    LEFT JOIN salesChannel sc
        ON oli.salesChannelId = sc.salesChannelId
),

monthly AS (
    SELECT
        emailMonth,
        opportunityLineItemId,
        advertiserAccountId,
        advertiserName,
        engagementType,
        productChannel,
        salesType,
        productName,
        salesChannelName,
        salesChannelSpeciality,
        salesChannelSalesTeam,
        doesThisScHaveAPrintPublication,
        SUM(contractedRevenue) as contractedRevenue,
        COUNT(DISTINCT named_struct(
            'emailId', emailId,
            'emailSendDate', emailSendDate,
            'opportunityLineItemId', opportunityLineItemId
        )) AS deployments,

        COUNT(DISTINCT named_struct(
            'emailId', emailId,
            'emailSendDate', emailSendDate,
            'opportunityLineItemId', opportunityLineItemId
        )) * 5 AS inventoryLevel
    FROM final
    WHERE deployment = 1
    GROUP BY
        emailMonth,
        opportunityLineItemId,
        advertiserAccountId,
        advertiserName,
        engagementType,
        productChannel,
        salesType,
        productName,
        salesChannelName,
        salesChannelSpeciality,
        salesChannelSalesTeam,
        doesThisScHaveAPrintPublication
)

SELECT * FROM monthly