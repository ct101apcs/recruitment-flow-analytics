"""
Load CSV data into Cassandra Data Lake
Run after Cassandra container is healthy
"""

import pandas as pd
from cassandra.cluster import Cluster
from cassandra.auth import PlainTextAuthProvider
import uuid
from datetime import datetime
import time
import sys
import os

# Connection settings
CASSANDRA_HOST = os.getenv('CASSANDRA_HOST', 'localhost')
CASSANDRA_PORT = int(os.getenv('CASSANDRA_PORT', 9042))
KEYSPACE = 'recruiting_logs'

def wait_for_cassandra(max_retries=30):
    """Wait for Cassandra to be ready"""
    for i in range(max_retries):
        try:
            cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
            session = cluster.connect()
            print(f"✅ Connected to Cassandra at {CASSANDRA_HOST}:{CASSANDRA_PORT}")
            cluster.shutdown()
            return True
        except Exception as e:
            print(f"⏳ Waiting for Cassandra... ({i+1}/{max_retries})")
            time.sleep(2)
    return False

def create_schema(session):
    """Create keyspace and tables"""
    print("📋 Creating schema...")
    
    # Create keyspace first
    try:
        session.execute("""
            CREATE KEYSPACE IF NOT EXISTS recruiting_logs
            WITH replication = {
                'class': 'SimpleStrategy',
                'replication_factor': 1
            }
        """)
        print("   ✅ Keyspace created")
    except Exception as e:
        print(f"   ⚠️  Keyspace creation warning: {e}")
    
    # Set keyspace
    session.set_keyspace('recruiting_logs')
    
    # Create tracking table
    try:
        session.execute("""
            CREATE TABLE IF NOT EXISTS tracking (
                create_time timeuuid,
                job_id int,
                custom_track text,
                bid double,
                campaign_id int,
                group_id int,
                publisher_id int,
                ts timestamp,
                bn text,
                cd int,
                de text,
                dl text,
                dt text,
                ed text,
                ev int,
                id text,
                md boolean,
                rl text,
                sr text,
                tz int,
                ua text,
                uid text,
                utm_campaign text,
                utm_content text,
                utm_medium text,
                utm_source text,
                utm_term text,
                v int,
                vp text,
                PRIMARY KEY (create_time, job_id)
            ) WITH CLUSTERING ORDER BY (job_id ASC)
        """)
        print("   ✅ Tracking table created")
    except Exception as e:
        print(f"   ⚠️  Table creation warning: {e}")
    
    # Create indexes
    try:
        session.execute("CREATE INDEX IF NOT EXISTS idx_tracking_custom_track ON tracking(custom_track)")
        session.execute("CREATE INDEX IF NOT EXISTS idx_tracking_campaign_id ON tracking(campaign_id)")
        print("   ✅ Indexes created")
    except Exception as e:
        print(f"   ⚠️  Index creation warning: {e}")
    
    print("✅ Schema created")

def load_tracking_data(session, csv_path):
    """Load tracking.csv into Cassandra"""
    print(f"📥 Loading tracking data from {csv_path}...")
    
    # Read CSV
    df = pd.read_csv(csv_path)
    print(f"   Found {len(df)} rows")
    
    # Filter out rows with null job_id (required for primary key)
    df_valid = df[df['job_id'].notna()].copy()
    skipped = len(df) - len(df_valid)
    if skipped > 0:
        print(f"   ℹ️  Filtered out {skipped} rows with null job_id (required for primary key)")
    print(f"   Processing {len(df_valid)} valid rows...")
    
    # Prepare insert statement
    insert_query = """
    INSERT INTO recruiting_logs.tracking 
    (create_time, job_id, custom_track, bid, campaign_id, group_id, publisher_id, 
     ts, bn, cd, de, dl, dt, ed, ev, id, md, rl, sr, tz, ua, uid,
     utm_campaign, utm_content, utm_medium, utm_source, utm_term, v, vp)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?)
    """
    prepared = session.prepare(insert_query)
    
    # Insert data
    success_count = 0
    error_count = 0
    
    for idx, row in df_valid.iterrows():
        try:
            # Parse create_time as UUID
            create_time = uuid.UUID(row['create_time'])
            
            # Parse timestamp
            ts = pd.to_datetime(row['ts']) if pd.notna(row['ts']) else None
            
            # Convert numeric fields (job_id is guaranteed non-null now)
            job_id = int(row['job_id'])
            bid = float(row['bid']) if pd.notna(row['bid']) else None
            campaign_id = int(row['campaign_id']) if pd.notna(row['campaign_id']) else None
            group_id = int(row['group_id']) if pd.notna(row['group_id']) else None
            publisher_id = int(row['publisher_id']) if pd.notna(row['publisher_id']) else None
            
            session.execute(prepared, (
                create_time,
                job_id,
                str(row['custom_track']) if pd.notna(row['custom_track']) else None,
                bid,
                campaign_id,
                group_id,
                publisher_id,
                ts,
                str(row['bn']) if pd.notna(row['bn']) else None,
                int(row['cd']) if pd.notna(row['cd']) else None,
                str(row['de']) if pd.notna(row['de']) else None,
                str(row['dl']) if pd.notna(row['dl']) else None,
                str(row['dt']) if pd.notna(row['dt']) else None,
                str(row['ed']) if pd.notna(row['ed']) else None,
                int(row['ev']) if pd.notna(row['ev']) else None,
                str(row['id']) if pd.notna(row['id']) else None,
                bool(row['md']) if pd.notna(row['md']) else None,
                str(row['rl']) if pd.notna(row['rl']) else None,
                str(row['sr']) if pd.notna(row['sr']) else None,
                int(row['tz']) if pd.notna(row['tz']) else None,
                str(row['ua']) if pd.notna(row['ua']) else None,
                str(row['uid']) if pd.notna(row['uid']) else None,
                str(row['utm_campaign']) if pd.notna(row['utm_campaign']) else None,
                str(row['utm_content']) if pd.notna(row['utm_content']) else None,
                str(row['utm_medium']) if pd.notna(row['utm_medium']) else None,
                str(row['utm_source']) if pd.notna(row['utm_source']) else None,
                str(row['utm_term']) if pd.notna(row['utm_term']) else None,
                int(row['v']) if pd.notna(row['v']) else None,
                str(row['vp']) if pd.notna(row['vp']) else None
            ))
            success_count += 1
            
            if success_count % 500 == 0:
                print(f"   Loaded {success_count}/{len(df_valid)} rows...")
                
        except Exception as e:
            error_count += 1
            if error_count < 5:  # Only print first few errors
                print(f"   ⚠️  Error at row {idx}: {e}")
    
    if error_count > 0:
        print(f"✅ Loaded {success_count} rows successfully ({error_count} errors)")
    else:
        print(f"✅ Loaded {success_count} rows successfully (no errors)")
    return success_count

def main():
    print("🚀 Cassandra Data Loader")
    print("=" * 50)
    
    # Wait for Cassandra
    if not wait_for_cassandra():
        print("❌ Cassandra is not available. Exiting.")
        sys.exit(1)
    
    # Connect
    cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
    session = cluster.connect()
    
    try:
        # Create schema
        create_schema(session)
        
        # Load tracking data
        tracking_path = os.path.join('data', 'raw', 'Cassandra', 'tracking.csv')
        if os.path.exists(tracking_path):
            load_tracking_data(session, tracking_path)
        else:
            print(f"⚠️  Tracking file not found: {tracking_path}")
        
        # Verify data
        print("\n📊 Verification:")
        result = session.execute("SELECT COUNT(*) FROM recruiting_logs.tracking")
        count = result.one()[0]
        print(f"   Total rows in tracking table: {count}")
        
        # Show sample
        print("\n📌 Sample data:")
        result = session.execute(
            "SELECT create_time, job_id, custom_track, campaign_id FROM recruiting_logs.tracking LIMIT 5"
        )
        for row in result:
            print(f"   {row.create_time} | Job: {row.job_id} | Track: {row.custom_track} | Campaign: {row.campaign_id}")
        
        print("\n✅ Data loading complete!")
        
    finally:
        cluster.shutdown()

if __name__ == '__main__':
    main()
