{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="class_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    -- Classification from detail table
    detail_classes as (
        select
            t.class_dim_key,
            t.class_id,
            t.class_name,
            t.last_modified_date
        from {{ ref("snp_detail") }} t
        where 
            t.dbt_valid_to is null
            and (t.class_id is not null or t.class_name is not null)
            {% if is_incremental() %}
                and t.last_modified_date > (
                    select coalesce(max(last_modified_date), '1900-01-01'::timestamp_ntz)
                    from {{ this }}
                )
            {% endif %}
    ),

    -- Classification from entry table
    entry_classes as (
        select
            t.classdimkey as class_dim_key,
            t.classid as class_id,
            t.classname as class_name,
            t.whenmodified as last_modified_date
        from {{ ref("snp_entry") }} t
        where 
            t.dbt_valid_to is null
            and (t.classid is not null or t.classname is not null)
            {% if is_incremental() %}
                and t.whenmodified > (
                    select coalesce(max(last_modified_date), '1900-01-01'::timestamp_ntz)
                    from {{ this }}
                )
            {% endif %}
    ),

    -- Union all classification sources
    all_classes as (
        select * from detail_classes
        union all
        select * from entry_classes
    ),

    -- Deduplicate and get latest record for each classification
    deduplicated as (
        select
            class_dim_key,
            class_id,
            class_name,
            last_modified_date,
            row_number() over (
                partition by coalesce(class_id, md5(class_name))
                order by last_modified_date desc nulls last
            ) as rn
        from all_classes
    ),

    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["coalesce(class_id, md5(class_name))"]) }} as class_unique_id,

            -- CLASSIFICATION IDENTIFIERS
            class_dim_key,
            class_id,
            class_name,
            class_name as class_full_name,

            -- CLASSIFICATION ATTRIBUTES
            'ACTIVE' as status,
            false as is_inactive,

            -- DATES / TIMESTAMPS
            last_modified_date,

            -- SURROGATE KEY
            {{ dbt_utils.generate_surrogate_key(["coalesce(class_id, md5(class_name))"]) }} as class_surr_id

        from deduplicated
        where rn = 1
    )

-- dbt uses this SELECT as the USING subquery for MERGE
select *
from source_rows