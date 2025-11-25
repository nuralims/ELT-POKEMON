{{ config(
    materialized = 'table'
) }}

SELECT DISTINCT
    ROW_NUMBER() OVER (ORDER BY type_name) AS type_id,
    type_name
FROM stg_pokemon_type
