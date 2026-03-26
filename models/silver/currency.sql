{#
-- Description: Incremental Load Script for Silver Layer - currency Table
-- Script Name: currency.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for currency table in the sage pipeline.
-- Data source version: --
-- Change History:
--   23-dec-2026 - Initial creation - Shivam Kumar
#}
{{
    config(
        materialized="incremental",
        unique_key="currency_id",
        incremental_strategy="merge",
        on_schema_change="append_new_columns",
    )
}}

with
    raw as (

        select *
        from {{ source("sage_bronze", "currency") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("updated_at") }}
                >= (select max(updated_at) from {{ this }})
            {% endif %}
    ),
    cleaned as (
        select
            {{ clean_string("currency_id") }} as currency_id,
            {{ clean_string("currency_name") }} as currency_name,
            {{ clean_string("symbol") }} as symbol,
            {{ safe_timestamp_ntz("created_at") }} as created_at,
            {{ safe_timestamp_ntz("updated_at") }} as updated_at,
            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
