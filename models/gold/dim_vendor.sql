{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="vendor_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Extract vendors from detail table (Sage doesn't have separate vendor table)
        select
            t.vendor_id,
            t.vendor_name,
            t.vendor_dim_key,
            t.vend_entity,
            t.last_modified_date,
            t.dbt_valid_to
        from {{ ref("snp_detail") }} t
        where 
            t.dbt_valid_to is null
            and t.vendor_id is not null
    ),

    -- Deduplicate vendors (may appear multiple times in detail)
    deduplicated as (
        select
            vendor_id,
            vendor_name,
            vendor_dim_key,
            vend_entity,
            last_modified_date,
            row_number() over (
                partition by vendor_id
                order by last_modified_date desc nulls last
            ) as rn
        from current_snapshot
    ),

    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["vendor_id"]) }} as vendor_unique_id,

            -- VENDOR IDENTIFIERS
            cast(vendor_id as varchar) as vendor_id,
            vendor_name,
            vendor_dim_key,
            
            -- VENDOR ATTRIBUTES
            vend_entity,
            'ACTIVE' as status,

            -- DATES / TIMESTAMPS
            last_modified_date,

            -- SURROGATE KEY
            {{ dbt_utils.generate_surrogate_key(["vendor_id"]) }} as vendor_surr_id

        from deduplicated
        where rn = 1

        {% if is_incremental() %}
            -- Only process changes newer than what's already loaded
            and last_modified_date > (
                select
                    coalesce(max(last_modified_date), '1900-01-01'::timestamp_ntz)
                from {{ this }}
            )
        {% endif %}
    )

-- dbt uses this SELECT as the USING subquery for MERGE
select *
from source_rows