{#
-- Description: Incremental Load Script for Silver Layer - customer Table
-- Script Name: customer.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for customer table in the sage pipeline.
-- Data source version: --
-- Change History:
--   23-dec-2026 - Initial creation - Shivam Kumar
#}
{{
    config(
        materialized="incremental",
        unique_key="customer_id",
        incremental_strategy="merge",
        on_schema_change="append_new_columns",
    )
}}

with
    raw as (

        select *
        from {{ source("sage_bronze", "customer") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }} >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ safe_integer("accountkey") }} as account_key,
            {{ safe_integer("araccount") }} as ar_account,
            {{ clean_string("araccounttitle") }} as ar_account_title,
            {{ clean_string("arinvoiceprinttemplateid") }}
            as ar_invoice_print_template_id,
            {{ safe_integer("createdby") }} as created_by,
            {{ clean_string("createdbyloginid") }} as created_by_login_id,
            {{ clean_string("customerid") }} as customer_id,
            {{ clean_string("custtype") }} as cust_type,
            {{ safe_integer("custtypekey") }} as cust_type_key,
            {{ clean_string("delivery_options") }} as delivery_options,
            {{ clean_string("displaycontact_cellphone") }} as display_contact_cellphone,
            {{ clean_string("displaycontact_companyname") }}
            as display_contact_company_name,
            {{ clean_string("displaycontact_contactname") }}
            as display_contact_contact_name,
            {{ clean_string("displaycontact_email_1") }} as display_contact_email_1,
            {{ clean_string("displaycontact_email_2") }} as display_contact_email_2,
            {{ clean_string("displaycontact_firstname") }}
            as display_contact_first_name,
            {{ clean_string("displaycontact_lastname") }} as display_contact_last_name,
            {{ clean_string("displaycontact_mailaddress_city") }}
            as display_contact_mail_address_city,
            {{ clean_string("status") }} as status,
            {{ safe_decimal("totaldue") }} as total_due,
            {{ safe_timestamp_ntz("whencreated") }} as created_date,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,
            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
