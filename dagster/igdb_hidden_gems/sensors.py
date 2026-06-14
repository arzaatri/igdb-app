import os

from dagster import sensor, RunRequest, SensorEvaluationContext
from dagster_aws.s3 import S3Resource
from dagster_aws.s3.sensor import get_s3_keys
from .jobs import hidden_gem_pipeline_job

@sensor(job=hidden_gem_pipeline_job)
def minio_hidden_gems_sensor(context: SensorEvaluationContext, minio_resource: S3Resource):
    # Use the resource instead of a global variable
    s3_session = minio_resource.get_client()
    
    new_keys = get_s3_keys(
        bucket="lakehouse",
        prefix="bronze/igdb/",
        since_last_run=context.cursor,
        s3_session=s3_session
    )
    
    for key in new_keys:
        yield RunRequest(run_key=key)
        
    context.update_cursor(new_keys[-1] if new_keys else None)
    
@sensor(job=hidden_gem_pipeline_job)
def igdb_new_data_sensor(context: SensorEvaluationContext):
    # Connect to MinIO
    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000", # Use 'minio' as the host inside Docker
        aws_access_key_id=os.getenv('MINIO_ACCESS_KEY'),
        aws_secret_access_key=os.getenv('MINIO_SECRET_KEY'),
    )
    
    bucket_name = "lakehouse"
    prefix = "bronze/igdb/"
    
    # 1. Get the list of files in the bronze folder
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=prefix)
    
    if "Contents" not in response:
        return # No files found, do nothing

    # 2. Get the name of the most recent file
    latest_file = max(response["Contents"], key=lambda x: x["LastModified"])["Key"]
    
    # 3. Check the "Cursor" (state) to see if we've already processed this specific file
    last_processed_file = context.cursor # context.cursor is a built-in string storage
    
    if latest_file != last_processed_file:
        # 4. Trigger the job and update the cursor to the new filename
        context.update_cursor(latest_file)
        yield RunRequest(
            run_key=latest_file, # run_key prevents duplicate runs for the same file
            run_config={} 
        )