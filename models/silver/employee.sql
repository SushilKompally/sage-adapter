{#
-- Description: Incremental Load Script for Silver Layer - employee Table
-- Script Name: employee.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for employee table in the sage pipeline.
-- Data source version: --
-- Change History:
--   23-dec-2026 - Initial creation - Shivam Kumar
#}
{{
    config(
        materialized="incremental",
        unique_key="employee_id",
        incremental_strategy="merge",
        on_schema_change="append_new_columns",
    )
}}

with
    raw as (

        select *
        from {{ source("sage_bronze", "employee") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }}
                >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ clean_string("contact_name") }} as contact_name,
            {{ safe_integer("contactkey") }} as contact_key,
            {{ safe_integer("createdby") }} as created_by,
            {{ clean_string("departmentid") }} as department_id,
            {{ safe_integer("departmentkey") }} as department_key,
            {{ safe_integer("class_id") }} as class_id,
            {{ clean_string("employeeid") }} as employee_id,
            {{ clean_string("employeetype") }} as employee_type,
            {{ safe_integer("emptypekey") }} as employee_type_id,
            {{ clean_string("entity") }} as entity_id,
            {{ clean_string("filepaymentservice") }} as file_payment_service,
            {{ safe_boolean("generic") }} as generic,
            {{ clean_string("locationid") }} as location_id,
            {{ safe_integer("locationkey") }} as location_key,
            {{ clean_string("megaentityid") }} as mega_entity_id,
            {{ safe_integer("megaentitykey") }} as mega_entity_key,
            {{ clean_string("megaentityname") }} as mega_entity_name,
            {{ safe_boolean("mergepaymentreq") }} as merge_payment_req,
            {{ safe_integer("modifiedby") }} as modified_by,
            {{ safe_integer("parentkey") }} as parent_key,
            {{ safe_boolean("paymentnotify") }} as payment_notify,
            {{ clean_string("personalinfo_companyname") }}
            as personal_info_company_name,
            {{ clean_string("personalinfo_contactname") }}
            as personal_info_contact_name,
            {{ clean_string("personalinfo_email_1") }} as personal_info_email_1,
            {{ clean_string("personalinfo_firstname") }} as personal_info_first_name,
            {{ clean_string("personalinfo_initial") }} as personal_info_initial,
            {{ clean_string("personalinfo_lastname") }} as personal_info_last_name,
            {{ clean_string("personalinfo_mailaddress_country") }}
            as personal_info_mail_address_country,
            {{ clean_string("personalinfo_mailaddress_countrycode") }}
            as personal_info_mail_address_country_code,
            {{ clean_string("personalinfo_phone_1") }} as personal_info_phone_1,
            {{ clean_string("personalinfo_printas") }} as personal_info_print_as,
            {{ safe_boolean("postactualcost") }} as post_actual_cost,
            {{ clean_string("record_url") }} as record_url,
            {{ safe_integer("recordno") }} as record_no,
            {{ clean_string("status") }} as status,
            {{ clean_string("supervisorid") }} as supervisor_id,
            {{ clean_string("supervisorname") }} as supervisor_name,
            {{ clean_string("title") }} as title,
            {{ safe_timestamp_ntz("whencreated") }} as created_date,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,
            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
