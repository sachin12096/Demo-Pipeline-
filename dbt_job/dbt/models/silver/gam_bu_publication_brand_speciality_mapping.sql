{{ config(
  materialized='table',
  tags=['silver', 'gam', 'mapping']
) }}

select
  Ad_Unit as adUnit,
  BU as speciality,
  PublicationJournal as publication,
  Note as note

from {{ source('bronze', 'gam_ad_unit_publication_bu_mapping') }}
