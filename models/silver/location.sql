{#
-- Description: Incremental Load Script for Silver Layer - location Table
-- Script Name: location.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for location table in the sage pipeline.
-- Data source version: --
-- Change History:
--   23-dec-2026 - Initial creation - Shivam Kumar
#}
{{
    config(
        materialized="incremental",
        unique_key="location_id",
        incremental_strategy="merge",
        on_schema_change="append_new_columns",
    )
}}

with
    raw as (

        select *
        from {{ source("sage_bronze", "location") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }}
                >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ clean_string("addresscountrydefault") }} as country,
            {{ clean_string("businessdays") }} as business_days,
            {{ safe_date("close_date") }} as close_date,
            {{ clean_string("contactinfo_contactname") }} as contact_info_contact_name,
            {{ clean_string("contactinfo_firstname") }} as contact_info_first_name,
            {{ clean_string("contactinfo_lastname") }} as contact_info_last_name,
            {{ clean_string("contactinfo_mailaddress_address_1") }}
            as contact_info_mail_address_1,
            {{ clean_string("contactinfo_mailaddress_city") }}
            as contact_info_mail_address_city,
            {{ clean_string("contactinfo_mailaddress_country") }}
            as contact_info_mail_address_country,
            {{ clean_string("contactinfo_mailaddress_countrycode") }}
            as contact_info_mail_address_country_code,
            {{ clean_string("contactinfo_mailaddress_state") }}
            as contact_info_mail_address_state,
            {{ safe_integer("contactinfo_mailaddress_zip") }}
            as contact_info_mail_address_zip,
            {{ clean_string("contactinfo_printas") }} as contact_info_print_as,
            {{ safe_integer("contactkey") }} as contact_key,
            {{ clean_string("cpm") }} as cpm,
            {{ safe_integer("createdby") }} as created_by,
            {{ clean_string("createdbyloginid") }} as created_by_login_id,
            {{ clean_string("custtitle") }} as cust_title,
            {{ clean_string("district_manager") }} as district_manager,
            {{ clean_string("entity") }} as entity,
            {{ clean_string("federalid") }} as federal_id,
            {{ safe_integer("firstmonth") }} as first_month,
            {{ safe_integer("firstmonthtax") }} as first_month_tax,
            {{ safe_boolean("has_ie_relation") }} as has_ie_relation,
            {{ safe_boolean("isroot") }} as is_root,
            {{ safe_date("location_cohort_open_date") }} as location_cohort_open_date,
            {{ safe_date("location_open_date") }} as location_open_date,
            {{ clean_string("locationid") }} as location_id,
            {{ clean_string("locationtype") }} as location_type,
            {{ clean_string("model_type") }} as model_type,
            {{ safe_integer("modifiedby") }} as modified_by,
            {{ clean_string("modifiedbyloginid") }} as modified_by_login_id,
            {{ clean_string("name") }} as name,
            {{ clean_string("parentid") }} as parent_id,
            {{ safe_integer("parentkey") }} as parent_key,
            {{ clean_string("parentname") }} as parent_name,
            {{ clean_string("project_type") }} as project_type,
            {{ clean_string("record_url") }} as record_url,
            {{ safe_integer("recordno") }} as record_no,
            {{ clean_string("reportprintas") }} as report_print_as,
            {{ clean_string("revenue_stream") }} as revenue_stream,
            {{ clean_string("site_status") }} as site_status,
            {{ clean_string("site_type") }} as site_type,
            {{ safe_integer("sort_order") }} as sort_order,
            {{ clean_string("stage") }} as stage,
            {{ safe_date("startdate") }} as start_date,
            {{ clean_string("status") }} as status,
            {{ clean_string("taxid") }} as tax_id,
            {{ clean_string("weekends") }} as weekends,
            {{ safe_timestamp_ntz("whencreated") }} as created_date,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,

            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
