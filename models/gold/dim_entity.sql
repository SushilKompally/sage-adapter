{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="entity_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    -- Customer entities from detail table
    customer_entities as (
        select
            cast(t.customer_id as varchar(128)) as entity_id,
            t.customer_name as entity_name,
            'CUSTOMER' as entity_type,
            t.customer_dim_key as entity_dim_key,
            cast(t.cust_entity as varchar(128)) as cust_entity,
            t.last_modified_date
        from {{ ref("snp_detail") }} t
        where 
            t.dbt_valid_to is null
            and t.customer_id is not null
            {% if is_incremental() %}
                and t.last_modified_date > (
                    select coalesce(max(last_modified_date), '1900-01-01'::timestamp_ntz)
                    from {{ this }}
                    where entity_type = 'CUSTOMER'
                )
            {% endif %}
    ),

    -- Vendor entities from detail table
    vendor_entities as (
        select
            cast(t.vendor_id as varchar(128)) as entity_id,
            t.vendor_name as entity_name,
            'VENDOR' as entity_type,
            t.vendor_dim_key as entity_dim_key,
            cast(t.vend_entity  as varchar(128)) as cust_entity,
            t.last_modified_date
        from {{ ref("snp_detail") }} t
        where 
            t.dbt_valid_to is null
            and t.vendor_id is not null
            {% if is_incremental() %}
                and t.last_modified_date > (
                    select coalesce(max(last_modified_date), '1900-01-01'::timestamp_ntz)
                    from {{ this }}
                    where entity_type = 'VENDOR'
                )
            {% endif %}
    ),

    -- Employee entities from employee snapshot
    employee_entities as (
        select
            cast(t.employee_id as varchar(128)) as entity_id,
            coalesce(
                concat_ws(' ', t.personal_info_first_name, t.personal_info_last_name),
                t.personal_info_contact_name,
                t.contact_name,
                t.employee_id
            ) as entity_name,
            'EMPLOYEE' as entity_type,
            null as entity_dim_key,
            cast(t.entity_id as varchar(128)) as cust_entity,
            t.last_modified_date
        from {{ ref("snp_employee") }} t
        where 
            t.dbt_valid_to is null
            and t.employee_id is not null
            {% if is_incremental() %}
                and t.last_modified_date > (
                    select coalesce(max(last_modified_date), '1900-01-01'::timestamp_ntz)
                    from {{ this }}
                    where entity_type = 'EMPLOYEE'
                )
            {% endif %}
    ),

    -- Union all entity types
    all_entities as (
        select * from customer_entities
        union all
        select * from vendor_entities
        union all
        select * from employee_entities
    ),

    -- Deduplicate and get latest record for each entity
    deduplicated as (
        select
            entity_id,
            entity_name,
            entity_type,
            entity_dim_key,
            cust_entity,
            last_modified_date,
            row_number() over (
                partition by entity_id, entity_type
                order by last_modified_date desc nulls last
            ) as rn
        from all_entities
    ),

    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["entity_id", "entity_type"]) }} as entity_unique_id,

            -- ENTITY IDENTIFIERS
            entity_id,
            entity_name,
            entity_type,
            entity_dim_key,
            cust_entity,

            -- DATES / TIMESTAMPS
            last_modified_date,

            -- SURROGATE KEY
            {{ dbt_utils.generate_surrogate_key(["entity_id", "entity_type"]) }} as entity_surr_id

        from deduplicated
        where rn = 1
    )

-- dbt uses this SELECT as the USING subquery for MERGE
select *
from source_rows