{#
-- Description: Incremental Load Script for Silver Layer - item Table
-- Script Name: item.sql
-- Created on: 23-jan-2026
-- Author: Shivam Kumar
-- Purpose:
--   Incremental load from Bronze to Silver for item table in the sage pipeline.
-- Data source version: --
-- Change History:
--   23-dec-2026 - Initial creation - Shivam Kumar
#}
{{
    config(
        materialized="incremental",
        unique_key="item_id",
        incremental_strategy="merge",
        on_schema_change="append_new_columns",
    )
}}

with
    raw as (

        select *
        from {{ source("sage_bronze", "item") }}
        where
            1 = 1
            {% if is_incremental() %}
                and {{ safe_timestamp_ntz("whenmodified") }}
                >= (select max(last_modified_date) from {{ this }})
            {% endif %}

    ),
    cleaned as (
        select
            {{ safe_boolean("allow_backorder") }} as allow_backorder,
            {{ safe_boolean("allowmultipletaxgrps") }} as allow_multiple_tax_grps,
            {{ safe_boolean("autoprintlabel") }} as auto_print_label,
            {{ safe_decimal("baseprice") }} as base_price,
            {{ clean_string("baseuom") }} as base_uom,
            {{ safe_boolean("buytoorder") }} as buy_to_order,
            {{ safe_boolean("cndefaultbundle") }} as cn_default_bundle,
            {{ safe_boolean("compliantitem") }} as compliant_item,
            {{ safe_boolean("computeforshortterm") }} as compute_for_short_term,
            {{ safe_boolean("contractenabled") }} as contract_enabled,
            {{ clean_string("cost_method") }} as cost_method,
            {{ safe_integer("createdby") }} as created_by,
            {{ clean_string("default_conversiontype") }} as default_conversion_type,
            {{ clean_string("default_replenishment_uom") }}
            as default_replenishment_uom,
            {{ safe_integer("defaultrevrectemplkey") }} as default_revrec_templ_key,
            {{ clean_string("defcontractdeferralstatus") }}
            as def_contract_deferral_status,
            {{ clean_string("defcontractdeliverystatus") }}
            as def_contract_delivery_status,
            {{ safe_integer("deferredrevacctkey") }} as deferred_rev_acct_key,
            {{ safe_boolean("dropship") }} as drop_ship,
            {{ safe_boolean("enable_replenishment") }} as enable_replenishment,
            {{ safe_boolean("enablefulfillment") }} as enable_fulfillment,
            {{ safe_boolean("enablelandedcost") }} as enable_landed_cost,
            {{ safe_boolean("engineeringapproval") }} as engineering_approval,
            {{ clean_string("extended_description") }} as description,
            {{ safe_boolean("giftcard") }} as gift_card,
            {{ clean_string("glgroup") }} as gl_group,
            {{ safe_integer("glgrpkey") }} as gl_grp_key,
            {{ safe_boolean("hasstartenddates") }} as has_start_end_dates,
            {{ safe_decimal("ionhand") }} as i_on_hand,
            {{ safe_decimal("ionorder") }} as i_on_order,
            {{ safe_boolean("issuplyitem") }} as is_supply_item,
            {{ safe_integer("itemglgroup_defrrglaccount_acctno") }}
            as item_gl_group_defrr_gl_account_acct_no,
            {{ clean_string("itemid") }} as item_id,
            {{ clean_string("itemtype") }} as item_type,
            {{ safe_decimal("iuncommitted") }} as i_uncommitted,
            {{ safe_integer("max_order_qty") }} as max_order_qty,
            {{ safe_integer("modifiedby") }} as modified_by,
            {{ safe_boolean("mrr") }} as mrr,
            {{ clean_string("name") }} as name,
            {{ clean_string("note") }} as note,
            {{ clean_string("productlineid") }} as product_line_id,
            {{ safe_integer("productlinerecordno") }} as product_line_record_no,
            {{ clean_string("producttype") }} as product_type,
            {{ safe_boolean("qualitycontrolapproval") }} as quality_control_approval,
            {{ clean_string("record_url") }} as record_url,
            {{ safe_integer("recordno") }} as record_no,
            {{ safe_integer("reorder_point") }} as reorder_point,
            {{ safe_integer("reorder_qty") }} as reorder_qty,
            {{ clean_string("replenishment_method") }} as replenishment_method,
            {{ safe_boolean("restricteditem") }} as restricted_item,
            {{ clean_string("revprinting") }} as rev_printing,
            {{ safe_integer("safety_stock") }} as safety_stock,
            {{ safe_boolean("safetyitem") }} as safety_item,
            {{ safe_boolean("salesapproval") }} as sales_approval,
            {{ safe_decimal("standard_cost") }} as standard_cost,
            {{ clean_string("status") }} as status,
            {{ safe_boolean("taxable") }} as taxable,
            {{ clean_string("uom_invuomdetail_unit") }} as uom_inv_uom_detail_unit,
            {{ safe_integer("uom_pouomdetail_convfactor") }}
            as uom_po_uom_detail_conv_factor,
            {{ clean_string("uom_pouomdetail_unit") }} as uom_po_uom_detail_unit,
            {{ safe_integer("uom_souomdetail_convfactor") }}
            as uom_so_uom_detail_conv_factor,
            {{ clean_string("uom_souomdetail_unit") }} as uom_so_uom_detail_unit,
            {{ clean_string("uomgrp") }} as uom_grp,
            {{ safe_integer("uomgrpkey") }} as uom_grp_key,
            {{ clean_string("vsoecategory") }} as vsoe_category,
            {{ clean_string("vsoedlvrstatus") }} as vsoe_dlvr_status,
            {{ clean_string("vsoerevdefstatus") }} as vsoe_rev_def_status,
            {{ safe_boolean("webenabled") }} as web_enabled,
            {{ safe_timestamp_ntz("whencreated") }} as created_date,
            {{ safe_date("whenlastreceived") }} as when_last_received,
            {{ safe_date("whenlastsold") }} as when_last_sold,
            {{ safe_timestamp_ntz("whenmodified") }} as last_modified_date,

            {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
        from raw
    )
select *
from cleaned
