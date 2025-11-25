{{ config(
    materialized = 'table'
) }}

WITH stat_dim AS (
    SELECT
        ROW_NUMBER() OVER (ORDER BY stat_name) AS stat_id,
        stat_name
    FROM stg_pokemon_stat
    GROUP BY stat_name
)

SELECT
    sps.pokemon_id,
    sd.stat_id,
    sps.base_stat,
    sps.effort
FROM stg_pokemon_stat sps
JOIN stat_dim sd
    ON sps.stat_name = sd.stat_name
