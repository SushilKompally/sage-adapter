{#
-- Description: Incremental Load Script for Silver Layer - batch Table
-- Script Name: account.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for batch table in the sage pipeline.
-- Data source version: --
-- Change History:
--   23-dec-2026 - Initial creation - Shivam Kumar
#}
{{
    config(
        materialized="incremental",
        unique_key="batch_no",
        incremental_strategy="merge",
        on_schema_change="append_new_columns",
    )
}}

with
    raw as (

        select *
        from {{ source("sage_bronze", "batch") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }}
                >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ safe_integer("baselocation") }} as base_location,
            {{ clean_string("baselocation_no") }} as base_location_no,
            {{ safe_date("batch_date") }} as batch_date,
            {{ clean_string("batch_title") }} as batch_title,
            {{ safe_integer("batchno") }} as batch_no,
            {{ safe_integer("createdby") }} as created_by,
            {{ clean_string("createdbyloginid") }} as created_by_login_id,
            {{ clean_string("journal") }} as journal,
            {{ clean_string("megaentityid") }} as mega_entity_id,
            {{ safe_integer("megaentitykey") }} as mega_entity_key,
            {{ clean_string("megaentityname") }} as mega_entity_name,
            {{ safe_timestamp_ntz("modified") }} as modified_date,
            {{ clean_string("modifiedbyid") }} as modified_by_id,
            {{ safe_integer("modifiedby") }} as modified_by,
            {{ clean_string("modifiedbyloginid") }} as modified_by_login_id,
            {{ clean_string("module") }} as module,
            {{ safe_integer("prbatchkey") }} as pr_batch_key,
            {{ safe_integer("rdepreciation_schedule") }} as r_depreciation_schedule,
            {{ clean_string("record_url") }} as record_url,
            {{ clean_string("recordno") }} as record_no,
            {{ clean_string("referenceno") }} as reference_no,
            {{ safe_date("reversed") }} as reversed_date,
            {{ safe_date("reversedfrom") }} as reversed_from,
            {{ safe_integer("reversedkey") }} as reversed_key,
            {{ safe_integer("rfixed_assets_log") }} as r_fixed_assets_log,
            {{ safe_integer("rpesentry") }} as r_pes_entry,
            {{ safe_integer("schopkey") }} as schop_key,
            {{ clean_string("state") }} as state,
            {{ safe_boolean("statistical") }} as statistical,
            {{ clean_string("supdocid") }} as sup_doc_id,
            {{ safe_integer("supdockey") }} as sup_doc_key,
            {{ clean_string("taximplications") }} as tax_implications,
            {{ clean_string("transactionsource") }} as transaction_source,
            {{ clean_string("userinfo_loginid") }} as user_info_login_id,
            {{ safe_integer("userkey") }} as user_key,
            {{ safe_timestamp_ntz("whencreated") }} as created_date,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,

            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
