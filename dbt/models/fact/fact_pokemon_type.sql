{{ config(
    materialized = 'table'
) }}

WITH type_dim AS (
    SELECT
        ROW_NUMBER() OVER (ORDER BY type_name) AS type_id,
        type_name
    FROM stg_pokemon_type
    GROUP BY type_name
)

SELECT
    spt.pokemon_id,
    td.type_id,
    spt.slot
FROM stg_pokemon_type spt
JOIN type_dim td
    ON spt.type_name = td.type_name
