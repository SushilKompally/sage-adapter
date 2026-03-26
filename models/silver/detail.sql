{#
-- Description: Incremental Load Script for Silver Layer - detail Table
-- Script Name: detail.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for detail table in the sage pipeline.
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
        from {{ source("sage_bronze", "detail") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }}
                >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ clean_string("accountno") }} as account_no,
            {{ clean_string("accounttitle") }} as account_title,
            {{ safe_boolean("adj") }} as adj,
            {{ safe_decimal("amount") }} as amount,
            {{ safe_integer("aucreatedby") }} as au_created_by,
            {{ safe_timestamp_ntz("auwhencreated") }} as au_created_date,
            {{ clean_string("basecurr") }} as base_currency,
            {{ safe_date("batch_date") }} as batch_date,
            {{ safe_integer("batch_no") }} as batch_no,
            {{ clean_string("batch_state") }} as batch_state,
            {{ clean_string("batch_title") }} as batch_title,
            {{ clean_string("batchkey") }} as batch_key,
            {{ clean_string("bookid") }} as book_id,
            {{ safe_boolean("classdimkey") }} as class_dim_key,
            {{ clean_string("classid") }} as class_id,
            {{ clean_string("classname") }} as class_name,
            {{ clean_string("cleared") }} as cleared,
            {{ safe_boolean("cleared_deprecated") }} as cleared_deprecated,
            {{ safe_date("clrdate") }} as clear_date,
            {{ clean_string("createdby") }} as created_by,
            {{ safe_decimal("creditamount") }} as credit_amount,
            {{ clean_string("currency") }} as currency,
            {{ safe_integer("custentity") }} as cust_entity,
            {{ safe_integer("customerdimkey") }} as customer_dim_key,
            {{ clean_string("customerid") }} as customer_id,
            {{ clean_string("customername") }} as customer_name,
            {{ safe_decimal("debitamount") }} as debit_amount,
            {{ clean_string("departmentid") }} as department_id,
            {{ clean_string("departmenttitle") }} as department_title,
            {{ clean_string("description") }} as description,
            {{ clean_string("docnumber") }} as doc_number,
            {{ clean_string("document") }} as document,
            {{ safe_date("entry_date") }} as entry_date,
            {{ clean_string("entry_state") }} as entry_state,
            {{ clean_string("entrydescription") }} as entry_description,
            {{ clean_string("financialentity") }} as financial_entity,
            {{ safe_integer("gldimrevenue_center") }} as gl_dim_revenue_center,
            {{ safe_integer("glentrykey") }} as gl_entry_key,
            {{ safe_integer("itemdimkey") }} as item_dim_key,
            {{ clean_string("itemid") }} as item_id,
            {{ clean_string("itemname") }} as item_name,
            {{ safe_integer("line_no") }} as line_no,
            {{ clean_string("locationid") }} as location_id,
            {{ clean_string("locationname") }} as location_name,
            {{ safe_timestamp_ntz("modified") }} as modified_date,
            {{ safe_integer("modifiedby") }} as modified_by,
            {{ clean_string("modulekey") }} as module_key,
            {{ safe_integer("ownershipkey") }} as ownership_key,
            {{ safe_boolean("prcleared") }} as pr_cleared,
            {{ safe_date("prclrdate") }} as pr_clear_date,
            {{ clean_string("prdescription") }} as pr_description,
            {{ safe_integer("projectdimkey") }} as project_dim_key,
            {{ clean_string("projectid") }} as project_id,
            {{ clean_string("projectname") }} as project_name,
            {{ safe_integer("rdepreciation_summary") }} as r_depreciation_summary,
            {{ clean_string("recordid") }} as record_id,
            {{ clean_string("recordno") }} as record_no,
            {{ clean_string("recordtype") }} as record_type,
            {{ clean_string("referenceno") }} as reference_no,
            {{ clean_string("state") }} as state,
            {{ safe_boolean("statistical") }} as statistical,
            {{ clean_string("symbol") }} as symbol,
            {{ safe_decimal("totaldue") }} as total_due,
            {{ safe_decimal("totalentered") }} as total_entered,
            {{ safe_decimal("totalpaid") }} as total_paid,
            {{ safe_integer("tr_type") }} as tr_type,
            {{ safe_decimal("trx_amount") }} as trx_amount,
            {{ safe_decimal("trx_creditamount") }} as trx_credit_amount,
            {{ safe_decimal("trx_debitamount") }} as trx_debit_amount,
            {{ safe_decimal("quantity") }} as quantity,
            {{ safe_integer("vendentity") }} as vend_entity,
            {{ safe_integer("vendordimkey") }} as vendor_dim_key,
            {{ safe_integer("vendorid") }} as vendor_id,
            {{ clean_string("vendorname") }} as vendor_name,
            {{ safe_integer("warehousedimkey") }} as warehouse_dim_key,
            {{ clean_string("warehouseid") }} as warehouse_id,
            {{ clean_string("warehousename") }} as warehouse_name,
            {{ safe_date("whencreated") }} as created_date,
            {{ safe_date("whendue") }} as when_due,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,
            {{ safe_date("whenpaid") }} as when_paid,
            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
