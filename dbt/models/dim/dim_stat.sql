{{ config(
    materialized = 'table'
) }}

SELECT DISTINCT
    ROW_NUMBER() OVER (ORDER BY stat_name) AS stat_id,
    stat_name
FROM stg_pokemon_stat
