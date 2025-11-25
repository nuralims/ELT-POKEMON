{{ config(
    materialized = 'table'
) }}

SELECT
    pokemon_id,
    pokemon_name,
    base_experience,
    height,
    weight,
    is_default
FROM stg_pokemon
