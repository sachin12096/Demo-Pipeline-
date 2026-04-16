{{ config(
    materialized='incremental',
    tags=['silver', 'gam', 'delivery']
) }}

select
    -- Dates
    cast(DATE as date) as date,
    cast(MONTH_AND_YEAR as timestamp) as monthAndYear,

    -- Ad unit & placement
    cast(Ad_unit_ID_1 as string) as adUnitId1,
    cast(Ad_unit_ID_2 as string) as adUnitId2,
    Ad_unit_1 as adUnitName1,
    Ad_unit_2 as adUnitName2,

    coalesce(cast(Ad_unit_ID_1 as string), cast(Ad_unit_ID_2 as string)) as adUnitTopId,
    coalesce(Ad_unit_1, Ad_unit_2) as adUnitTopName,

    cast(LINE_ITEM_ID as string) as lineItemId,
    LINE_ITEM_NAME as lineItemName,
    LINE_ITEM_TYPE as lineItemType,
    cast(ORDER_ID as string) as orderId,
    ORDER_NAME as orderName,
    cast(ADVERTISER_ID as string) as advertiserId,
    ADVERTISER_NAME as advertiserName,
    cast(PLACEMENT_ID as string) as placementId,
    PLACEMENT_NAME as placementName,
    cast(CREATIVE_ID as string) as creativeId,
    CREATIVE_NAME as creativeName,
    CREATIVE_TYPE as creativeType,
    CREATIVE_SIZE as creativeSize,

    -- Geo / device
    cast(COUNTRY_CRITERIA_ID as string) as countryCriteriaId,
    COUNTRY_NAME as countryName,
    cast(DEVICE_CATEGORY_ID as string) as deviceCategoryId,
    DEVICE_CATEGORY_NAME as deviceCategoryName,
    MOBILE_INVENTORY_TYPE as mobileInventoryType,

    -- Commercial & line item
    cast(LINE_ITEM_PRIORITY as int) as lineItemPriority,
    {{ to_float('LINE_ITEM_COST_PER_UNIT') }} as lineItemCostPerUnit,
    LINE_ITEM_COST_TYPE as lineItemCostType,
    LINE_ITEM_CURRENCY_CODE as lineItemCurrencyCode,
    {{ to_bigint('LINE_ITEM_GOAL_QUANTITY') }} as lineItemGoalQuantity,
    {{ to_bigint('LINE_ITEM_CONTRACTED_QUANTITY') }} as lineItemContractedQuantity,
    cast(LINE_ITEM_CREATIVE_START_DATE as timestamp) as lineItemCreativeStartDate,
    cast(LINE_ITEM_CREATIVE_END_DATE as timestamp) as lineItemCreativeEndDate,
    ORDER_SALESPERSON as orderSalesperson,
    CF56642_Value as quantitySold,

    -- Metrics
    {{ to_bigint('AD_SERVER_IMPRESSIONS') }} as adServerImpressions,
    {{ to_bigint('AD_SERVER_CLICKS') }} as adServerClicks,
    {{ to_float('AD_SERVER_CTR') }} as adServerCtr,
    {{ to_bigint('AD_SERVER_ACTIVE_VIEW_VIEWABLE_IMPRESSIONS') }} as adServerActiveViewViewableImpressions,
    {{ to_float('AD_SERVER_ACTIVE_VIEW_REVENUE') }} as adServerActiveViewRevenue,
    {{ to_float('AD_SERVER_WITHOUT_CPD_AVERAGE_ECPM') }} as adServerWithoutCpdAverageEcpm,
    {{ to_float('AD_SERVER_WITH_CPD_AVERAGE_ECPM') }} as adServerWithCpdAverageEcpm,
    {{ to_float('TOTAL_LINE_ITEM_LEVEL_ALL_REVENUE') }} as totalLineItemLevelAllRevenue,
    {{ to_float('TOTAL_LINE_ITEM_LEVEL_CPM_AND_CPC_REVENUE') }} as totalLineItemLevelCpmAndCpcRevenue,
    {{ to_bigint('TOTAL_LINE_ITEM_LEVEL_IMPRESSIONS') }} as totalLineItemLevelImpressions,
    {{ to_bigint('TOTAL_LINE_ITEM_LEVEL_CLICKS') }} as totalLineItemLevelClicks,

    cast(null as bigint) as adServerActiveViewMeasurableImpressions,
    cast(null as bigint) as adServerActiveViewNonViewableImpressions,

    current_timestamp() as extractedDate

from {{ source('bronze', 'gam_historical_master') }}
{% if is_incremental() %}
where DATE > (select max(date) from {{ this }})
{% endif %}
