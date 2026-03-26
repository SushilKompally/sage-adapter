{#
-- Description: Incremental Load Script for Silver Layer - reporting_period Table
-- Script Name: reporting_period.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for reporting_period table in the sage pipeline.
-- Data source version: --
-- Change History:
--   23-dec-2026 - Initial creation - Shivam Kumar
#}
{{
    config(
        materialized="incremental",
        unique_key="record_no",
        incremental_strategy="merge",
        on_schema_change="append_new_columns",
    )
}}

with
    raw as (

        select *
        from {{ source("sage_bronze", "reporting_period") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }}
                >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ safe_boolean("budgeting") }} as budgeting,
            {{ safe_decimal("datetype") }} as date_type,
            {{ safe_date("end_date") }} as end_date,
            {{ clean_string("header_1") }} as header_1,
            {{ clean_string("header_2") }} as header_2,
            {{ clean_string("name") }} as name,
            {{ clean_string("record_url") }} as record_url,
            {{ safe_integer("recordno") }} as record_no,
            {{ safe_date("start_date") }} as start_date,
            {{ clean_string("status") }} as status,
            {{ safe_timestamp_ntz("whencreated") }} as created_date,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,

            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
