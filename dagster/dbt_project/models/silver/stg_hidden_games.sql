{{
    config(
        unique_key='game_id',
        on_schema_change='append_new_columns',
        materialized='external',
        location='s3://lakehouse/silver/igdb/hidden_gems.parquet',
        format='parquet'
    )
}}

WITH raw_data AS (
    --SELECT * FROM {{ source('dagster', 'raw_igdb_games') }}
    SELECT * FROM read_json_auto('s3://lakehouse/bronze/igdb/raw_igdb_games.json')
)

SELECT
    id AS game_id,
    name,
    summary,
    rating,
    aggregated_rating,
    aggregated_rating_count,
    updated_at,
    -- Gem Index calculation
    (rating * (1 / (NULLIF(aggregated_rating_count, 0) + 1))) AS gem_index,
    genres,
    themes
FROM raw_data
WHERE rating >= 80 
  AND aggregated_rating_count < 50

{% if is_incremental() %}
  -- Only look at records updated after the max timestamp in the current table
  AND updated_at > (SELECT max(updated_at) FROM {{ this }})
{% endif %}