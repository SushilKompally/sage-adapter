{#
-- Description: Incremental Load Script for Silver Layer - department Table
-- Script Name: department.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for department table in the sage pipeline.
-- Data source version: --
-- Change History:
--   23-dec-2026 - Initial creation - Shivam Kumar
#}
{{
    config(
        materialized="incremental",
        unique_key="department_id",
        incremental_strategy="merge",
        on_schema_change="append_new_columns",
    )
}}

with
    raw as (

        select *
        from {{ source("sage_bronze", "department") }}
        where
            1 = 1
            {% if is_incremental() %}
                and whenmodified >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ safe_integer("createdby") }} as created_by,
            {{ clean_string("custtitle") }} as cust_title,
            {{ clean_string("departmentid") }} as department_id,
            {{ safe_integer("modifiedby") }} as modified_by,
            {{ clean_string("parentid") }} as parent_id,
            {{ safe_integer("parentkey") }} as parent_key,
            {{ clean_string("parentname") }} as parent_name,
            {{ clean_string("record_url") }} as record_url,
            {{ safe_integer("recordno") }} as record_no,
            {{ clean_string("status") }} as status,
            {{ clean_string("supervisorid") }} as supervisor_id,
            {{ safe_integer("supervisorkey") }} as supervisor_key,
            {{ clean_string("supervisorname") }} as supervisor_name,
            {{ clean_string("title") }} as department_name,
            {{ safe_timestamp_ntz("whencreated") }} as created_date,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,
            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
