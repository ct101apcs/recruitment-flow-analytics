import pandas as pd
import mysql.connector
from mysql.connector import Error
import time
import sys
import os

# Connection settings
MYSQL_CONFIG = {
    'host': os.getenv('MYSQL_HOST', 'localhost'),
    'port': int(os.getenv('MYSQL_PORT', 3306)),
    'user': os.getenv('MYSQL_USER', 'etl_user'),
    'password': os.getenv('MYSQL_PASSWORD', 'etl_password'),
    'database': 'recruitment_warehouse'
}

def wait_for_mysql(max_retries=30):
    """Wait for MySQL to be ready"""
    for i in range(max_retries):
        try:
            conn = mysql.connector.connect(**MYSQL_CONFIG)
            conn.close()
            print(f"✅ Connected to MySQL at {MYSQL_CONFIG['host']}:{MYSQL_CONFIG['port']}")
            return True
        except Error as e:
            print(f"⏳ Waiting for MySQL... ({i+1}/{max_retries})")
            time.sleep(2)
    return False

def load_dimension_table(cursor, table_name, csv_path, column_mapping=None):
    """Load CSV into a dimension table"""
    print(f"\n📥 Loading {table_name} from {csv_path}...")
    
    if not os.path.exists(csv_path):
        print(f"   ⚠️  File not found: {csv_path}")
        return 0
    
    # Read CSV
    df = pd.read_csv(csv_path)
    print(f"   Found {len(df)} rows, {len(df.columns)} columns")
    
    if len(df) == 0:
        print(f"   ⚠️  Empty file, skipping")
        return 0
    
    # Apply column mapping if provided
    if column_mapping:
        df = df.rename(columns=column_mapping)
    
    # Build INSERT statement
    columns = ', '.join(df.columns)
    placeholders = ', '.join(['%s'] * len(df.columns))
    insert_query = f"INSERT IGNORE INTO {table_name} ({columns}) VALUES ({placeholders})"
    
    # Insert data
    success_count = 0
    error_count = 0
    
    for idx, row in df.iterrows():
        try:
            values = tuple(None if pd.isna(val) else val for val in row)
            cursor.execute(insert_query, values)
            success_count += 1
            
            if (idx + 1) % 100 == 0:
                print(f"   Loaded {idx + 1}/{len(df)} rows...")
                
        except Error as e:
            error_count += 1
            if error_count < 3:  # Only print first few errors
                print(f"   ⚠️  Error at row {idx}: {e}")
    
    print(f"   ✅ Loaded {success_count} rows ({error_count} errors)")
    return success_count

def main():
    print("🚀 MySQL Data Warehouse Loader")
    print("=" * 50)
    
    # Wait for MySQL
    if not wait_for_mysql():
        print("❌ MySQL is not available. Exiting.")
        sys.exit(1)
    
    # Connect
    try:
        conn = mysql.connector.connect(**MYSQL_CONFIG)
        cursor = conn.cursor()
        
        print("\n📊 Loading dimension tables...")
        
        data_dir = os.path.join('data', 'raw', 'MySQL')
        
        # Load tables in correct order (respecting foreign keys)
        tables_to_load = [
            # Independent tables first
            ('dim_publisher', 'master_publisher.csv', None),
            ('dim_client', 'company.csv', {'id': 'client_id'}),
            
            # Tables with foreign keys
            ('dim_campaign', 'campaign.csv', {
                'id': 'campaign_id',
                'campaign_name': 'name',
                'company_id': 'client_id',
                'budget_total': 'budget',
                'budget_total': 'remaining'
            }),
            
            ('dim_group', 'group.csv', {
                'id': 'group_id',
                'group_name': 'name'
            }),
            
            ('dim_job', 'job.csv', {
                'id': 'job_id',
                'title': 'job_title'
            }),
        ]
        
        total_loaded = 0
        
        for table_name, csv_file, mapping in tables_to_load:
            csv_path = os.path.join(data_dir, csv_file)
            count = load_dimension_table(cursor, table_name, csv_path, mapping)
            total_loaded += count
            conn.commit()
        
        print(f"\n✅ Total rows loaded: {total_loaded}")
        
        # Verify data
        print("\n📊 Verification:")
        verification_queries = [
            "SELECT COUNT(*) as count, 'dim_publisher' as table_name FROM dim_publisher",
            "SELECT COUNT(*) as count, 'dim_client' as table_name FROM dim_client",
            "SELECT COUNT(*) as count, 'dim_campaign' as table_name FROM dim_campaign",
            "SELECT COUNT(*) as count, 'dim_group' as table_name FROM dim_group",
            "SELECT COUNT(*) as count, 'dim_job' as table_name FROM dim_job"
        ]
        
        for query in verification_queries:
            try:
                cursor.execute(query)
                result = cursor.fetchone()
                if result:
                    print(f"   {result[1]}: {result[0]} rows")
            except Error as e:
                print(f"   ⚠️  Could not verify a table: {e}")
        
        print("\n✅ Dimension tables loaded successfully!")
        
    except Error as e:
        print(f"❌ MySQL Error: {e}")
        sys.exit(1)
        
    finally:
        if conn.is_connected():
            cursor.close()
            conn.close()

if __name__ == '__main__':
    main()
