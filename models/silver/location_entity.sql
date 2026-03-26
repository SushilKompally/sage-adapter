{#
-- Description: Incremental Load Script for Silver Layer - location_entity Table
-- Script Name: location_entity.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for location_entity table in the sage pipeline.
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
        from {{ source("sage_bronze", "location_entity") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }}
                >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ clean_string("accountingtype") }} as accounting_type,
            {{ clean_string("addresscountrydefault") }} as address_country_default,
            {{ clean_string("businessdays") }} as business_days,
            {{ safe_integer("createdby") }} as created_by,
            {{ clean_string("custtitle") }} as cust_title,
            {{ safe_boolean("defaultpartialexempt") }} as default_partial_exempt,
            {{ safe_boolean("enablelegalcontact") }} as enable_legal_contact,
            {{ safe_boolean("enablelegalcontact_tpar") }} as enable_legal_contact_tpar,
            {{ clean_string("entity") }} as entity,
            {{ clean_string("federalid") }} as federal_id,
            {{ safe_integer("firstmonth") }} as first_month,
            {{ safe_integer("firstmonthtax") }} as first_month_tax,
            {{ safe_boolean("has_ie_relation") }} as has_ie_relation,
            {{ clean_string("islimitedentity") }} as is_limited_entity,
            {{ safe_boolean("isroot") }} as is_root,
            {{ clean_string("legalcountrycode") }} as legal_country_code,
            {{ clean_string("locationid") }} as location_id,
            {{ safe_integer("modifiedby") }} as modified_by,
            {{ clean_string("name") }} as name,
            {{ clean_string("opcountry") }} as op_country,
            {{ safe_boolean("partialexempt") }} as partial_exempt,
            {{ clean_string("record_url") }} as record_url,
            {{ safe_integer("recordno") }} as record_no,
            {{ clean_string("reportprintas") }} as report_print_as,
            {{ safe_date("startopen") }} as start_open,
            {{ clean_string("status") }} as status,
            {{ safe_date("statutoryreportingperiod") }} as statutory_reporting_period,
            {{ clean_string("taxid") }} as tax_id,
            {{ clean_string("weekends") }} as weekends,
            {{ safe_timestamp_ntz("whencreated") }} as created_date,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,
            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
