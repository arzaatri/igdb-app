from dagster import define_asset_job, AssetSelection
from dagster_dbt import dbt_assets

from .assets import raw_igdb_games

# 1. Define the selection of assets to run
# This selects our IGDB asset AND all dbt models
igdb_and_dbt_selection = AssetSelection.assets(["dagster", "raw_igdb_games"]) | AssetSelection.groups("silver")

# 2. Create the Job
hidden_gem_pipeline_job = define_asset_job(
    name="hidden_gem_pipeline_job",
    selection=igdb_and_dbt_selection,
)