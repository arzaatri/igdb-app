from dagster import Definitions, load_assets_from_modules
from . import assets, jobs, sensors

# Load all assets from the assets module automatically
all_assets = load_assets_from_modules([assets])

defs = Definitions(
    assets=all_assets,
    jobs=[jobs.hidden_gem_pipeline_job],
    sensors=[sensors.igdb_new_data_sensor],
    resources={
        "dbt": assets.dbt_resource,
    },
)