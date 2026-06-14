import duckdb
import os

# Configuration (Matches your Docker environment)
MINIO_REGION = "us-east-1"
MINIO_ENDPOINT = "minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"

def run_smoke_test():
    print("🚀 Starting Smoke Test...")
    
    # Initialize DuckDB
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{MINIO_ENDPOINT}';")
    con.execute(f"SET s3_access_key_id='{MINIO_ACCESS_KEY}';")
    con.execute(f"SET s3_secret_access_key='{MINIO_SECRET_KEY}';")
    con.execute("SET s3_use_ssl=false; SET s3_url_style='path';")

    try:
        # 1. Check Bronze Layer (Raw JSON)
        print("Checking Bronze Layer...")
        bronze_count = con.execute("SELECT count(*) FROM read_json_auto('s3://lakehouse/bronze/igdb/*.json')").fetchone()[0]
        print(f"✅ Bronze Check Passed: Found {bronze_count} raw records.")

        # 2. Check Silver Layer (Transformed Parquet)
        print("Checking Silver Layer...")
        silver_data = con.execute("SELECT name, rating, gem_index FROM read_parquet('s3://lakehouse/silver/igdb/*.parquet') LIMIT 3").fetchall()
        
        if silver_data:
            print(f"✅ Silver Check Passed: Successfully read 'gem_index' from Parquet.")
            for row in silver_data:
                print(f"   - Sample Gem: {row[0]} (Rating: {row[1]}, Score: {row[2]:.2f})")
        
        print("\n✨ SMOKE TEST PASSED: Your pipeline is fully functional!")

    except Exception as e:
        print(f"❌ SMOKE TEST FAILED: {e}")

if __name__ == "__main__":
    run_smoke_test()