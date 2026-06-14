import os
import json
from functools import cache
import requests
import boto3
from dagster import asset, AssetExecutionContext, MaterializeResult, Config, MetadataValue
from dagster_dbt import DbtCliResource, dbt_assets
from pathlib import Path


# Configuration for MinIO (Local S3)
MINIO_CONFIG = {
    "endpoint_url": os.getenv("MINIO_ENDPOINT"),
    "aws_access_key_id": os.getenv("MINIO_ACCESS_KEY"),
    "aws_secret_access_key": os.getenv("MINIO_SECRET_KEY"),
}

IGDB_CLIENT_ID = os.getenv("IGDB_CLIENT_ID")
IGDB_CLIENT_SECRET = os.getenv("IGDB_CLIENT_SECRET")

DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR")
dbt_resource = DbtCliResource(project_dir=DBT_PROJECT_DIR)

class IGDBConfig(Config):
    # Default to 0 (the beginning of time) if no cursor exists
    last_updated_timestamp: int = 0
    
    
@asset(key_prefix="dagster", group_name="ingestion")
def raw_igdb_games(context: AssetExecutionContext) -> MaterializeResult:
    """Fetches high-rated but low-popularity games from IGDB API."""
    
    # 1. MAINTAIN STATE (Retrieve the cursor)
    # Dagster stores the 'cursor' from the last successful run
    last_materialization = context.instance.get_latest_materialization_event(context.asset_key)
    
    if last_materialization:
        # Pull the 'last_timestamp' we saved in the previous run
        cursor_val = last_materialization.asset_materialization.metadata.get("last_timestamp").value
    else:
        cursor_val = 0  # Fallback for the very first run
    
    ### TODO: Verify caching
    token = get_igdb_token()
    headers = {
        'Client-ID': IGDB_CLIENT_ID,
        'Authorization': f'Bearer {token}',
    }

    # Hidden gem definition: Rating > 80, but fewer than 50 critic reviews
    query = f"""
    fields name, rating, aggregated_rating, aggregated_rating_count, follows, hypes, genres.name, themes.name, keywords.name, summary, storyline, screenshots.url, updated_at;
    where rating > 80 & aggregated_rating_count < 50 & version_parent = null & updated_at > {cursor_val};
    sort updated_at asc;
    limit 500;
    """
    
    response = requests.post("https://api.igdb.com/v4/games", headers=headers, data=query)
    games_data = response.json()
    
    if not games_data:
        return MaterializeResult(metadata={"status": "no new data"}) 

    # 3. UPDATE THE CURSOR
    # Find the max updated_at in this batch to use as the next starting point
    latest_updated = games_data[-1]['updated_at'] if games_data else cursor_val

    # Load to MinIO (Local Data Lake)
    s3 = boto3.client("s3", **MINIO_CONFIG)
    file_name = "raw_igdb_games.json"
    
    s3.put_object(
        Bucket="lakehouse",
        Key=f"bronze/igdb/{file_name}",
        Body=json.dumps(games_data)
    )

    return MaterializeResult(
        metadata={
            "last_timestamp": MetadataValue.int(latest_updated),
            "records_pulled": len(games_data),
            "s3_path": f"s3://lakehouse/bronze/igdb/{file_name}",
        }
    )
    
@dbt_assets(manifest=os.path.join(DBT_PROJECT_DIR, "target", "manifest.json"))
def igdb_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()
    
@cache
def get_igdb_token():
    auth_url = f"https://id.twitch.tv/oauth2/token?client_id={IGDB_CLIENT_ID}&client_secret={IGDB_CLIENT_SECRET}&grant_type=client_credentials"
    resp = requests.post(auth_url).json()
    token = resp['access_token']
    return token