{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    tags=['gold', 'dashboard5']
) }}

WITH sf AS (
    SELECT * FROM {{ ref('salesforce_opportunity_line_metrics') }}
),

fin AS (
    SELECT * FROM {{ ref('netsuite_financials') }}
),

joined AS (
    SELECT
        sf.opportunityId,
        sf.opportunityLineItemId,
        sf.contractedRevenue AS contractedRevenue,
        sf.adPages,
        sf.dealName,
        sf.stageName,
        sf.issueDate,
        sf.royaltyAmount,
        sf.advertiserName,
        sf.agencyName,
        sf.partnerName,
        sf.isWon,
        sf.productName,
        sf.salesType,
        sf.engagementType,
        sf.productChannel,
        sf.salesChannelName,
        sf.salesChannelSpeciality,
        sf.salesChannelSalesTeam,
        sf.doesThisScHaveAPrintPublication,

        -- Financials (opportunity-level, applied per payment)
        fin.invoicedAmount AS invoiceRevenue,
        fin.collectedAmount AS collectedRevenue,
        fin.tranDate AS paymentDate

    FROM sf
    LEFT JOIN fin
        ON fin.opportunityId = sf.opportunityId
),

agg AS (
    SELECT
        issueDate AS activityDate,
        opportunityId,
        opportunityLineItemId,
        MAX(salesChannelName) AS salesChannelName,
        MAX(salesChannelSpeciality) AS salesChannelSpeciality,
        MAX(salesChannelSalesTeam) AS salesChannelSalesTeam,
        MAX(CAST(doesThisScHaveAPrintPublication AS INT)) AS doesThisScHaveAPrintPublication,
        MAX(salesType) AS salesType,
        MAX(engagementType) AS engagementType,
        MAX(productChannel) AS productChannel,
        MAX(dealName) AS dealName,
        MAX(issueDate) AS issueDate,
        MAX(advertiserName) AS advertiserName,
        MAX(agencyName) AS agencyName,
        MAX(partnerName) AS partnerName,
        MAX(productName) AS productName,
        MAX(isWon) AS isWon,
        MAX(stageName) AS stageName,

        MAX(collectedRevenue) AS collectedRevenue,
        MAX(contractedRevenue) AS contractedRevenue,
        MAX(royaltyAmount) AS royaltyAmount,
        MAX(adPages) AS adPages

    FROM joined
    GROUP BY 1,2,3
)

SELECT * FROM agg


{% if is_incremental() %}
WHERE activityDate >= (SELECT MAX(activityDate) FROM {{ this }})
{% endif %}
