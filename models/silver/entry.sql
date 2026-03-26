{#
-- Description: Incremental Load Script for Silver Layer - entry Table
-- Script Name: entry.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for entry table in the sage pipeline.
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
        from {{ source("sage_bronze", "entry") }}
        where 1 = 1 {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }}
                >= (select max(whenmodified) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ safe_integer("accountkey") }} as account_key,
            {{ clean_string("accountno") }} as accountno,
            {{ clean_string("accounttitle") }} as accounttitle,
            {{ safe_boolean("adj") }} as adj,
            {{ safe_decimal("amount") }} as amount,
            {{ clean_string("basecurr") }} as basecurr,
            {{ safe_date("batch_date") }} as batch_date,
            {{ safe_integer("batch_number") }} as batch_number,
            {{ clean_string("batchno") }} as batchno,
            {{ clean_string("batchtitle") }} as batchtitle,
            {{ safe_boolean("billable") }} as billable,
            {{ safe_integer("classdimkey") }} as classdimkey,
            {{ clean_string("classid") }} as classid,
            {{ clean_string("classname") }} as classname,
            {{ clean_string("cleared") }} as cleared,
            {{ safe_date("clrdate") }} as clrdate,
            {{ safe_integer("createdby") }} as createdby,
            {{ clean_string("createdbyloginid") }} as createdbyloginid,
            {{ clean_string("currency") }} as currency,
            {{ safe_integer("customerdimkey") }} as customerdimkey,
            {{ clean_string("customerid") }} as customerid,
            {{ clean_string("customername") }} as customername,
            {{ clean_string("department") }} as department,
            {{ safe_integer("departmentkey") }} as departmentkey,
            {{ clean_string("departmentttitle") }} as departmenttitle,
            {{ clean_string("description") }} as description,
            {{ clean_string("document") }} as document,
            {{ safe_date("entry_date") }} as entry_date,
            {{ safe_date("exch_rate_date") }} as exch_rate_date,
            {{ safe_integer("exch_rate_type_id") }} as exch_rate_type_id,
            {{ safe_decimal("exchange_rate") }} as exchange_rate,
            {{ safe_integer("gldimrevenue_center") }} as gldimrevenue_center,
            {{ safe_integer("itemdimkey") }} as itemdimkey,
            {{ clean_string("itemid") }} as itemid,
            {{ clean_string("itemname") }} as itemname,
            {{ safe_integer("line_no") }} as line_no,
            {{ clean_string("location") }} as location,
            {{ safe_integer("locationkey") }} as locationkey,
            {{ clean_string("locationname") }} as locationname,
            {{ safe_integer("modifiedby") }} as modifiedby,
            {{ clean_string("modifiedbyloginid") }} as modifiedbyloginid,
            {{ safe_integer("projectdimkey") }} as projectdimkey,
            {{ clean_string("projectid") }} as projectid,
            {{ clean_string("projectname") }} as projectname,
            {{ safe_integer("rdepreciation_summary") }} as rdepreciation_summary,
            {{ clean_string("record_url") }} as record_url,
            {{ clean_string("recordno") }} as record_no,
            {{ clean_string("state") }} as state,
            {{ safe_boolean("statistical") }} as statistical,
            {{ safe_integer("tr_type") }} as tr_type,
            {{ safe_decimal("trx_amount") }} as trx_amount,
            {{ safe_integer("userno") }} as userno,
            {{ safe_integer("vendordimkey") }} as vendordimkey,
            {{ safe_integer("vendorid") }} as vendorid,
            {{ clean_string("vendorname") }} as vendorname,
            {{ safe_integer("warehousedimkey") }} as warehousedimkey,
            {{ clean_string("warehouseid") }} as warehouseid,
            {{ clean_string("warehousename") }} as warehousename,
            {{ safe_timestamp_ntz("whencreated") }} as whencreated,
            {{ safe_timestamp_ntz("whenmodified") }} as whenmodified,

            {{ safe_timestamp_ntz("current_timestamp()") }}  as silver_load_date
        from raw
    )
select *
from cleaned