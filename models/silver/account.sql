{#
-- Description: Incremental Load Script for Silver Layer - account Table
-- Script Name: account.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for account table in the sage pipeline.
-- Data source version: --
-- Change History:
--   23-dec-2026 - Initial creation - Shivam Kumar
#}
{{
    config(
        materialized="incremental",
        unique_key="account_no",
        incremental_strategy="merge",
        on_schema_change="append_new_columns",
    )
}}

with
    raw as (

        select *
        from {{ source("sage_bronze", "account") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }}
                >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            -- primary key
            {{ clean_string("accountno") }} as account_no,
            {{ clean_string("accounttype") }} as account_type,
            {{ clean_string("alternativeaccount") }} as alternative_account,
            {{ clean_string("category") }} as category,
            {{ safe_integer("categorykey") }} as category_key,
            {{ safe_integer("closetoacctkey") }} as close_to_acct_key,
            {{ safe_integer("closingaccountno") }} as closing_account_no,
            {{ clean_string("closingaccounttitle") }} as closing_account_title,
            {{ clean_string("closingtype") }} as closing_type,
            {{ safe_integer("createdby") }} as created_by,
            {{ clean_string("createdbyloginid") }} as created_by_login_id,
            {{ safe_boolean("enable_glmatching") }} as enable_gl_matching,
            {{ safe_integer("modifiedby") }} as modified_by,
            {{ clean_string("modifiedbyloginid") }} as modified_by_login_id,
            {{ clean_string("normalbalance") }} as normal_balance,
            {{ clean_string("record_url") }} as record_url,
            {{ safe_integer("recordno") }} as record_no,
            {{ safe_boolean("requireclass") }} as require_class,
            {{ safe_boolean("requirecustomer") }} as require_customer,
            {{ safe_boolean("requiredept") }} as require_dept,
            {{ safe_boolean("requireemployee") }} as require_employee,
            {{ safe_boolean("requiregldimrevenue_center") }}
            as require_gldim_revenue_center,
            {{ safe_boolean("requireitem") }} as require_item,
            {{ safe_boolean("requireloc") }} as require_loc,
            {{ safe_boolean("requireproject") }} as require_project,
            {{ safe_boolean("requirevendor") }} as require_vendor,
            {{ safe_boolean("requirewarehouse") }} as require_warehouse,
            {{ clean_string("status") }} as status,
            {{ safe_boolean("subledgercontrolon") }} as subledger_control_on,
            {{ safe_boolean("taxable") }} as taxable,
            {{ clean_string("title") }} as title,
            {{ safe_timestamp_ntz("whencreated") }} as created_date,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,
            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date

        from raw
    )
select *
from cleaned
