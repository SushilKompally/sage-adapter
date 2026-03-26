{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="employee_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Only take the *current* version of each employee from the snapshot
        select t.* from {{ ref("snp_employee") }} t where t.dbt_valid_to is null
    ),

    source_rows as (
        select
            -- PRIMARY KEY (deterministic)
            {{ dbt_utils.generate_surrogate_key(["employee_id"]) }} as employee_unique_id,

            -- DETAILS
            t.contact_name as employee_name,
            t.employee_id as employee_id,
            t.created_date,
            t.department_id,
            t.class_id,
            t.personal_info_email_1 as email,
            t.employee_type_id,
            t.entity_id,
            t.status as is_inactive,
            t.location_id,
            t.mega_entity_id as subsidiary,
            t.title,

            -- date/timestamp
            t.last_modified_date,

            -- surrogate key
            {{ dbt_utils.generate_surrogate_key(["employee_id"]) }} as employee_surr_id


        -- If you need additional derived timestamps, add here
        from current_snapshot t

        {% if is_incremental() %}
            -- Only process changes newer than what's already loaded
            where
                t.last_modified_date > (
                    select
                        coalesce(max(last_modified_date), '1900-01-01'::timestamp_ntz)
                    from {{ this }}
                )
        {% endif %}
    )

-- dbt uses this SELECT as the USING subquery for MERGE
select *
from source_rows
